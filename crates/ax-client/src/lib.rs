//! Product-neutral AX transport for an admitted agent-session specification.

use agent_session_contract::SessionSpec;
use anyhow::{Context, Result};
use std::{collections::BTreeMap, net::IpAddr, time::Duration};
use tonic::{transport::Channel, Code, Request};

mod wire {
    pub mod ax {
        pub mod v1alpha1 {
            tonic::include_proto!("ax.v1alpha1");
        }
    }

    pub mod substrate {
        pub mod ateapi {
            pub mod v1 {
                tonic::include_proto!("substrate.ateapi.v1");
            }
        }
    }
}

use wire::ax::v1alpha1 as api;
use api::{
    ax_client::AxClient, CreateTaskRequest, DeleteGatewayRequest, DeleteTaskRequest, EnvVar,
    Gateway, GatewayRef, GatewaySpec, GetTaskRequest, ObjectMeta, Profile, ResourcesSpec,
    ResourceList, Task, TaskSpec, TaskState, UpdateGatewayRequest,
};
use wire::substrate::ateapi::v1::{EgressRule, HttpsRule, Ports};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeLocator {
    pub atespace: String,
    pub task: String,
    pub actor: String,
}

impl RuntimeLocator {
    pub fn upstream(&self) -> String {
        format!("ax://{}/{}/", self.atespace, self.actor)
    }
}

#[derive(Clone)]
pub struct AgentAxClient {
    client: AxClient<Channel>,
    timeout: Duration,
}

impl AgentAxClient {
    pub fn connect_lazy(endpoint: String) -> Result<Self> {
        let endpoint = tonic::transport::Endpoint::from_shared(endpoint)?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(300));
        Ok(Self {
            client: AxClient::new(endpoint.connect_lazy()),
            timeout: Duration::from_secs(180),
        })
    }

    pub async fn running(&self, atespace: &str, task_name: &str) -> Result<Option<RuntimeLocator>> {
        validate_ax_name(atespace)?;
        validate_ax_name(task_name)?;
        let mut client = self.client.clone();
        match client
            .get_task(self.request(GetTaskRequest {
                atespace: atespace.into(),
                name: task_name.into(),
            }))
            .await
        {
            Ok(response) => Ok(running_locator(atespace, task_name, &response.into_inner())),
            Err(status) if status.code() == Code::NotFound => Ok(None),
            Err(status) => Err(status).context("inspect AX task"),
        }
    }

    pub async fn ensure(
        &self,
        atespace: &str,
        task_name: &str,
        spec: &SessionSpec,
        runtime_env: BTreeMap<String, String>,
        egress_hosts: Vec<(String, u16)>,
    ) -> Result<RuntimeLocator> {
        spec.validate()?;
        validate_ax_name(atespace)?;
        validate_ax_name(task_name)?;
        let mut runtime_env = runtime_env;
        if !spec.routes.is_empty() {
            runtime_env.insert(
                "AGENT_SESSION_ROUTES".into(),
                serde_json::to_string(&spec.routes)?,
            );
        }
        let metadata = ObjectMeta {
            name: task_name.into(),
            atespace: atespace.into(),
            create_time: None,
            uid: String::new(),
        };
        let gateway = Gateway {
            api_version: "ax.io/v1alpha1".into(),
            kind: "Gateway".into(),
            metadata: Some(metadata.clone()),
            spec: Some(GatewaySpec {
                egress: https_egress_rules(egress_hosts)?,
            }),
        };
        let task = Task {
            api_version: "ax.io/v1alpha1".into(),
            kind: "Task".into(),
            metadata: Some(metadata),
            spec: Some(TaskSpec {
                profile: Some(Profile {
                    image: spec.runtime.image.clone(),
                    resources: Some(ResourcesSpec {
                        limits: Some(ResourceList {
                            cpu: spec.runtime.resources.limit_cpu.clone(),
                            memory: spec.runtime.resources.limit_memory.clone(),
                        }),
                    }),
                    ate_template: None,
                }),
                commands: spec.runtime.command.clone(),
                env: runtime_env
                    .into_iter()
                    .map(|(name, value)| EnvVar { name, value })
                    .collect(),
                workspace: None,
                debug: false,
                config: None,
                goal: None,
                gateway: Some(GatewayRef {
                    name: task_name.into(),
                }),
                session_id: spec.session_id.to_string(),
            }),
            status: None,
        };
        let mut client = self.client.clone();
        match client
            .get_task(self.request(GetTaskRequest {
                atespace: atespace.into(),
                name: task_name.into(),
            }))
            .await
        {
            Ok(response) => {
                let existing = response.into_inner();
                if let Some(locator) = running_locator(atespace, task_name, &existing) {
                    return Ok(locator);
                }
                client
                    .delete_task(self.request(DeleteTaskRequest {
                        atespace: atespace.into(),
                        name: task_name.into(),
                    }))
                    .await
                    .context("delete prior AX task")?;
                self.await_absent(atespace, task_name).await?;
            }
            Err(status) if status.code() == Code::NotFound => {}
            Err(status) => return Err(status).context("inspect AX task"),
        }
        // A running actor retains the gateway rules paired with its environment.
        client
            .update_gateway(self.request(UpdateGatewayRequest {
                gateway: Some(gateway),
            }))
            .await
            .context("apply AX gateway")?;
        let mut current = match client
            .create_task(self.request(CreateTaskRequest { task: Some(task) }))
            .await
        {
            Ok(response) => response.into_inner(),
            Err(status) if uncertain_mutation(status.code()) => {
                self.observe_uncertain_task_create(&mut client, atespace, task_name, status)
                    .await?
            }
            Err(status) => return Err(status).context("create AX task"),
        };
        let deadline = tokio::time::Instant::now() + self.timeout;
        loop {
            let status = current.status.as_ref().context("AX task omitted status")?;
            if status.state == TaskState::Running as i32 {
                validate_ax_name(&status.actor)?;
                return Ok(RuntimeLocator {
                    atespace: atespace.into(),
                    task: task_name.into(),
                    actor: status.actor.clone(),
                });
            }
            if status.state == TaskState::Crashed as i32 {
                anyhow::bail!("AX task entered crashed state");
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("AX task did not reach running before deadline");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            current = tokio::time::timeout_at(
                deadline,
                client.get_task(self.request(GetTaskRequest {
                    atespace: atespace.into(),
                    name: task_name.into(),
                })),
            )
            .await
            .context("AX readiness observation exceeded deadline")?
            .context("observe AX task")?
            .into_inner();
        }
    }

    pub async fn remove(&self, atespace: &str, task_name: &str) -> Result<()> {
        validate_ax_name(atespace)?;
        validate_ax_name(task_name)?;
        let mut client = self.client.clone();
        if let Err(status) = client
            .delete_task(self.request(DeleteTaskRequest {
                atespace: atespace.into(),
                name: task_name.into(),
            }))
            .await
        {
            if status.code() != Code::NotFound {
                return Err(status).context("delete AX task");
            }
        }
        self.await_absent(atespace, task_name).await?;
        if let Err(status) = client
            .delete_gateway(self.request(DeleteGatewayRequest {
                atespace: atespace.into(),
                name: task_name.into(),
            }))
            .await
        {
            if status.code() != Code::NotFound {
                return Err(status).context("delete AX gateway");
            }
        }
        Ok(())
    }

    async fn await_absent(&self, atespace: &str, task_name: &str) -> Result<()> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut client = self.client.clone();
        loop {
            let observation = tokio::time::timeout_at(
                deadline,
                client.get_task(self.request(GetTaskRequest {
                    atespace: atespace.into(),
                    name: task_name.into(),
                })),
            )
            .await
            .context("AX task-removal observation exceeded deadline")?;
            match observation {
                Err(status) if status.code() == Code::NotFound => return Ok(()),
                Ok(_) => {}
                Err(status) => return Err(status).context("await AX task removal"),
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("prior AX task was not removed before deadline");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn observe_uncertain_task_create(
        &self,
        client: &mut AxClient<Channel>,
        atespace: &str,
        task_name: &str,
        submission_error: tonic::Status,
    ) -> Result<Task> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        loop {
            let observation = match tokio::time::timeout_at(
                deadline,
                client.get_task(self.request(GetTaskRequest {
                    atespace: atespace.into(),
                    name: task_name.into(),
                })),
            )
            .await
            {
                Ok(observation) => observation,
                Err(_) => {
                    return Err(submission_error)
                        .context("AX task create outcome remained uncertain before deadline")
                }
            };
            match classify_uncertain_observation(observation) {
                Ok(Some(task)) => return Ok(task),
                Ok(None) => {}
                Err(status) => return Err(status).context("observe uncertain AX task create"),
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(submission_error)
                    .context("AX task create outcome remained uncertain before deadline");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.set_timeout(self.timeout);
        request
    }
}

fn running_locator(atespace: &str, task_name: &str, task: &Task) -> Option<RuntimeLocator> {
    let status = task.status.as_ref()?;
    (status.state == TaskState::Running as i32 && validate_ax_name(&status.actor).is_ok()).then(
        || RuntimeLocator {
            atespace: atespace.into(),
            task: task_name.into(),
            actor: status.actor.clone(),
        },
    )
}

fn https_egress_rules(hosts: Vec<(String, u16)>) -> Result<Vec<EgressRule>> {
    let mut ports_by_host = BTreeMap::<String, Vec<i32>>::new();
    for (host, port) in hosts {
        if host.parse::<IpAddr>().is_ok() || host.contains('/') {
            continue;
        }
        if port == 0 {
            anyhow::bail!("invalid AX egress port");
        }
        ports_by_host
            .entry(host)
            .or_default()
            .push(i32::from(port));
    }
    Ok(ports_by_host
        .into_iter()
        .map(|(hostname, mut numbers)| {
            numbers.sort_unstable();
            numbers.dedup();
            EgressRule {
                http: None,
                https: Some(HttpsRule {
                    hostnames: vec![hostname],
                    ports: Some(Ports {
                        all: None,
                        numbers,
                    }),
                }),
                tls_passthrough: None,
            }
        })
        .collect())
}

fn uncertain_mutation(code: Code) -> bool {
    matches!(
        code,
        Code::Cancelled | Code::Unknown | Code::DeadlineExceeded | Code::Unavailable
    )
}

fn classify_uncertain_observation(
    observation: std::result::Result<tonic::Response<Task>, tonic::Status>,
) -> std::result::Result<Option<Task>, tonic::Status> {
    match observation {
        Ok(response) => Ok(Some(response.into_inner())),
        Err(status) if status.code() == Code::NotFound || uncertain_mutation(status.code()) => {
            Ok(None)
        }
        Err(status) => Err(status),
    }
}

fn validate_ax_name(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 63
        || value.starts_with('-')
        || value.ends_with('-')
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        anyhow::bail!("invalid AX name");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_transport_names_and_locator() {
        assert!(validate_ax_name("coach-0199d9d2").is_ok());
        assert!(validate_ax_name("Coach/unsafe").is_err());
        let locator = RuntimeLocator {
            atespace: "coach-user".into(),
            task: "session-one".into(),
            actor: "actor-one".into(),
        };
        assert_eq!(locator.upstream(), "ax://coach-user/actor-one/");
    }

    #[test]
    fn only_running_tasks_with_valid_actors_can_be_reused() {
        let mut task = Task::default();
        assert!(running_locator("coach-user", "session-one", &task).is_none());
        task.status = Some(api::TaskStatus {
            actor: "actor-one".into(),
            state: TaskState::Running as i32,
            ..Default::default()
        });
        assert_eq!(
            running_locator("coach-user", "session-one", &task)
                .unwrap()
                .actor,
            "actor-one"
        );
        task.status.as_mut().unwrap().actor = "bad/name".into();
        assert!(running_locator("coach-user", "session-one", &task).is_none());
        let status = task.status.as_mut().unwrap();
        status.actor = "actor-one".into();
        status.state = TaskState::Deleting as i32;
        assert!(running_locator("coach-user", "session-one", &task).is_none());
    }

    #[test]
    fn classifies_only_ambiguous_transport_failures_as_uncertain() {
        for code in [
            Code::Cancelled,
            Code::Unknown,
            Code::DeadlineExceeded,
            Code::Unavailable,
        ] {
            assert!(uncertain_mutation(code), "{code:?}");
        }
        for code in [
            Code::InvalidArgument,
            Code::NotFound,
            Code::AlreadyExists,
            Code::FailedPrecondition,
            Code::PermissionDenied,
            Code::Unauthenticated,
        ] {
            assert!(!uncertain_mutation(code), "{code:?}");
        }
    }

    #[test]
    fn uncertain_start_observation_converges_on_the_committed_named_task() {
        let committed = Task {
            api_version: "ax.io/v1alpha1".into(),
            kind: "Task".into(),
            metadata: Some(ObjectMeta {
                name: "coach-session".into(),
                atespace: "coach-user".into(),
                create_time: None,
                uid: String::new(),
            }),
            spec: None,
            status: None,
        };
        let observations = [
            Err(tonic::Status::not_found("not visible yet")),
            Err(tonic::Status::unavailable("retry observation")),
            Ok(tonic::Response::new(committed.clone())),
        ];

        let mut resolved = None;
        for observation in observations {
            if let Some(task) = classify_uncertain_observation(observation).unwrap() {
                resolved = Some(task);
                break;
            }
        }
        assert_eq!(resolved, Some(committed));

        let terminal =
            classify_uncertain_observation(Err(tonic::Status::permission_denied("terminal")))
                .unwrap_err();
        assert_eq!(terminal.code(), Code::PermissionDenied);
    }
}
