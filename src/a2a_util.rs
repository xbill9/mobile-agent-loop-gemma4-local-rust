//! A2A plumbing: serve an async handler as an A2A v1.0 agent (JSON-RPC at
//! `/jsonrpc`, HTTP+JSON at `/rest`, card at `/.well-known/agent-card.json`),
//! and call a remote agent.
//!
//! Requests and replies are text plus an optional JSON data part. Hosts use
//! the data part for operations (`{"op": "arrive", ...}`); a travelling agent
//! rides in it as a JSON string, so its numbers are not turned into floats by
//! the protobuf `Struct` the data part is carried in.

use std::sync::Arc;

use a2a::event::StreamResponse;
use a2a::*;
use a2a_client::{A2AClient, A2AClientFactory, Transport, agent_card::AgentCardResolver};
use a2a_server::*;
use futures::channel::mpsc;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use serde_json::Value;

/// What a handler receives and returns: text plus an optional data part.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reply {
    pub text: String,
    pub data: Option<Value>,
}

/// Sends `working` status updates while a handler runs.
#[derive(Clone)]
pub struct Progress(mpsc::UnboundedSender<Event>);

impl Progress {
    pub fn send(&self, text: impl Into<String>, data: Option<Value>) {
        let _ = self.0.unbounded_send(Event::Progress(text.into(), data));
    }
}

enum Event {
    Progress(String, Option<Value>),
    Done(anyhow::Result<Reply>),
}

pub type Handler =
    Arc<dyn Fn(Reply, Progress) -> BoxFuture<'static, anyhow::Result<Reply>> + Send + Sync>;

/// Identity of a served agent.
pub struct AgentInfo {
    pub name: String,
    pub description: String,
    pub skill_id: String,
    pub skill_name: String,
    pub skill_description: String,
}

struct HandlerExecutor(Handler);

fn status(state: TaskState, message: Option<Message>) -> TaskStatus {
    TaskStatus {
        state,
        message,
        timestamp: Some(chrono::Utc::now()),
    }
}

fn parts(text: String, data: Option<Value>) -> Vec<Part> {
    let mut p = vec![Part::text(text)];
    if let Some(d) = data {
        p.push(Part::data(d));
    }
    p
}

fn agent_message(task_id: &TaskId, context_id: &str, parts: Vec<Part>) -> Message {
    let mut m = Message::new(Role::Agent, parts);
    m.task_id = Some(task_id.clone());
    m.context_id = Some(context_id.to_string());
    m
}

/// All text parts of the request, joined.
pub fn request_text(message: Option<&Message>) -> String {
    message
        .map(|m| {
            m.parts
                .iter()
                .filter_map(|p| p.as_text())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

impl AgentExecutor for HandlerExecutor {
    fn execute(
        &self,
        ctx: ExecutorContext,
    ) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
        let (tx, rx) = mpsc::unbounded();
        let request = ctx
            .message
            .as_ref()
            .map(|m| message_reply(&m.parts))
            .unwrap_or_default();
        let fut = (self.0)(request, Progress(tx.clone()));
        tokio::spawn(async move {
            let result = fut.await;
            let _ = tx.unbounded_send(Event::Done(result));
        });
        let (task_id, context_id) = (ctx.task_id.clone(), ctx.context_id.clone());
        let working = StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
            task_id: task_id.clone(),
            context_id: context_id.clone(),
            status: status(TaskState::Working, None),
            metadata: None,
        });
        let updates = rx.map(move |ev| {
            Ok(match ev {
                Event::Progress(text, data) => {
                    StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
                        task_id: task_id.clone(),
                        context_id: context_id.clone(),
                        status: status(
                            TaskState::Working,
                            Some(agent_message(&task_id, &context_id, parts(text, data))),
                        ),
                        metadata: None,
                    })
                }
                Event::Done(Ok(reply)) => StreamResponse::Task(Task {
                    id: task_id.clone(),
                    context_id: context_id.clone(),
                    status: status(
                        TaskState::Completed,
                        Some(agent_message(
                            &task_id,
                            &context_id,
                            vec![Part::text(reply.text.clone())],
                        )),
                    ),
                    artifacts: Some(vec![Artifact {
                        artifact_id: new_artifact_id(),
                        name: Some("reply".into()),
                        description: None,
                        parts: parts(reply.text, reply.data),
                        metadata: None,
                        extensions: None,
                    }]),
                    history: None,
                    metadata: None,
                }),
                Event::Done(Err(e)) => {
                    tracing::error!("handler failed: {e:#}");
                    StreamResponse::Task(Task {
                        id: task_id.clone(),
                        context_id: context_id.clone(),
                        status: status(
                            TaskState::Failed,
                            Some(agent_message(
                                &task_id,
                                &context_id,
                                vec![Part::text(format!("{e:#}"))],
                            )),
                        ),
                        artifacts: None,
                        history: None,
                        metadata: None,
                    })
                }
            })
        });
        Box::pin(futures::stream::once(async { Ok(working) }).chain(updates))
    }

    fn cancel(&self, ctx: ExecutorContext) -> BoxStream<'static, Result<StreamResponse, A2AError>> {
        let event = StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
            task_id: ctx.task_id.clone(),
            context_id: ctx.context_id.clone(),
            status: status(TaskState::Canceled, None),
            metadata: None,
        });
        Box::pin(futures::stream::once(async { Ok(event) }))
    }
}

pub fn agent_card(info: &AgentInfo, base: &str) -> AgentCard {
    AgentCard {
        name: info.name.clone(),
        description: info.description.clone(),
        version: env!("CARGO_PKG_VERSION").into(),
        provider: None,
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: Some(false),
            extensions: None,
            extended_agent_card: None,
        },
        skills: vec![AgentSkill {
            id: info.skill_id.clone(),
            name: info.skill_name.clone(),
            description: info.skill_description.clone(),
            tags: vec!["mobile-agent".into(), "gemma".into()],
            examples: None,
            input_modes: None,
            output_modes: None,
            security_requirements: None,
        }],
        default_input_modes: vec!["text/plain".into()],
        default_output_modes: vec!["text/plain".into(), "application/json".into()],
        supported_interfaces: vec![
            AgentInterface::new(format!("{base}/jsonrpc"), TRANSPORT_PROTOCOL_JSONRPC),
            AgentInterface::new(format!("{base}/rest"), TRANSPORT_PROTOCOL_HTTP_JSON),
        ],
        security_schemes: None,
        security_requirements: None,
        documentation_url: None,
        icon_url: None,
        signatures: None,
    }
}

/// Serve `handler` as an A2A agent at `addr`, advertised at `base`, with
/// `extra` (plain HTTP routes) merged in.
pub async fn serve(
    info: AgentInfo,
    addr: &str,
    base: &str,
    handler: Handler,
    extra: axum::Router,
) -> anyhow::Result<()> {
    let request_handler = Arc::new(DefaultRequestHandler::new(
        HandlerExecutor(handler),
        InMemoryTaskStore::new(),
    ));
    let card = Arc::new(StaticAgentCard::new(agent_card(&info, base)));
    let app = axum::Router::new()
        .nest(
            "/jsonrpc",
            a2a_server::jsonrpc::jsonrpc_router(request_handler.clone()),
        )
        .nest("/rest", a2a_server::rest::rest_router(request_handler))
        .merge(a2a_server::agent_card::agent_card_router(card))
        .merge(extra);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(
        "{} on {addr}, card {base}/.well-known/agent-card.json",
        info.name
    );
    axum::serve(listener, app).await?;
    Ok(())
}

/// The remote agent's own answer that it did not do what was asked. Any other
/// error leaves open whether it did.
#[derive(Debug)]
pub struct Refused(pub String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

/// A connected remote agent.
pub struct Remote {
    pub name: String,
    client: A2AClient<Box<dyn Transport>>,
}

impl Remote {
    /// Resolve the card at `base_url` and connect with the first transport it offers.
    pub async fn connect(base_url: &str) -> anyhow::Result<Self> {
        let card = AgentCardResolver::new(None)
            .resolve(base_url)
            .await
            .map_err(|e| anyhow::anyhow!("agent card at {base_url}: {e}"))?;
        let client = A2AClientFactory::builder()
            .build()
            .create_from_card(&card)
            .await
            .map_err(|e| anyhow::anyhow!("connect to {}: {e}", card.name))?;
        Ok(Self {
            name: card.name,
            client,
        })
    }

    fn request(text: &str, data: Option<Value>) -> SendMessageRequest {
        let mut parts = vec![Part::text(text)];
        if let Some(d) = data {
            parts.push(Part::data(d));
        }
        SendMessageRequest {
            message: Message::new(Role::User, parts),
            configuration: None,
            metadata: None,
            tenant: None,
        }
    }

    /// Send one message and wait for the finished task.
    pub async fn ask(&self, text: &str) -> anyhow::Result<Reply> {
        self.ask_data(text, None).await
    }

    /// Send text plus a data part and wait for the finished task.
    pub async fn ask_data(&self, text: &str, data: Option<Value>) -> anyhow::Result<Reply> {
        let resp = self
            .client
            .send_message(&Self::request(text, data))
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", self.name))?;
        match resp {
            SendMessageResponse::Task(t) => {
                task_reply(&t).map_err(|e| Refused(format!("{}: {e}", self.name)).into())
            }
            SendMessageResponse::Message(m) => Ok(message_reply(&m.parts)),
        }
    }

    /// Send one message and stream status updates and the final task.
    pub async fn stream(
        &self,
        text: &str,
    ) -> anyhow::Result<BoxStream<'static, Result<StreamResponse, A2AError>>> {
        self.client
            .send_streaming_message(&Self::request(text, None))
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", self.name))
    }
}

/// Text and data parts of a part list.
pub fn message_reply(parts: &[Part]) -> Reply {
    let text = parts
        .iter()
        .filter_map(|p| p.as_text())
        .collect::<Vec<_>>()
        .join("\n");
    let data = parts.iter().find_map(|p| match &p.content {
        PartContent::Data(v) => Some(v.clone()),
        _ => None,
    });
    Reply { text, data }
}

/// The reply of a finished task: its first artifact, else its status message.
/// A failed task is an error carrying the agent's message.
pub fn task_reply(t: &Task) -> anyhow::Result<Reply> {
    let status_text = t
        .status
        .message
        .as_ref()
        .map(|m| message_reply(&m.parts).text)
        .unwrap_or_default();
    if t.status.state != TaskState::Completed {
        anyhow::bail!("task {:?}: {status_text}", t.status.state);
    }
    if let Some(a) = t.artifacts.as_ref().and_then(|a| a.first()) {
        return Ok(message_reply(&a.parts));
    }
    Ok(Reply {
        text: status_text,
        data: None,
    })
}
