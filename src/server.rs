//! 服务端：实现 workspace / session 两个 service，并用 `Router` / `RpcRouter` 显式组织。

use core::future::IntoFuture;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};

use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};
use anyhow::{Result, anyhow};
use compio::net::UnixListener;
use gen_mcf2::gen_may_cancel_future;
use mm_ptr::Shared;
use mptp_cs_smoke::{ApiV1, ApiV2, Session, SessionService, Workspace, WorkspaceService};
use mptp_smux::serving::{MptpServer, Router};
use rpc_core_v1::{
    ServingConfig,
    messaging::{RpcError, RpcResult},
    serving::RpcRouter,
    x_deps::{abs_mm::CoreAlloc, abs_mptp::spec::Status, abs_smux::conn::TrConnection},
};
use rpc_svc_macro::rpc;
use smux_v1::connection::Dock;

use crate::conn::{Conn, Role, build_conn};

/// 服务端配置。
type SrvCfg = ServingConfig<Conn>;

/// 协议约定的服务垛口。
const K_DOCK: u32 = 0x80u32;

/// 监听时最多挂起多少条入向邀请。
const K_LISTEN_RESERVE: usize = 8usize;

/// 一次调用返回 ready future；内存操作本身是同步的。
#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(Ready, pub(crate), new(pub(crate)))]
async fn ready_<'f, T, TyTok>(value: RpcResult<T>, cancel: TyTok) -> RpcResult<T>
where
    T: 'f,
    TyTok: TrCancellationToken,
{
    let _ = cancel;
    value
}

/// 服务端的内存 store。
#[derive(Default)]
struct Store {
    workspaces_: BTreeMap<u64, Workspace>,
    sessions_: BTreeMap<u64, Session>,
    next_id_: u64,
}

impl Store {
    fn next_id_(&mut self) -> u64 {
        let id = self.next_id_;
        self.next_id_ += 1u64;
        id
    }

    fn create_workspace_(&mut self, name: String) -> Workspace {
        let workspace = Workspace {
            id: self.next_id_(),
            name,
        };
        self.workspaces_.insert(workspace.id, workspace.clone());
        workspace
    }

    fn list_workspaces_(&self) -> Vec<Workspace> {
        self.workspaces_.values().cloned().collect()
    }

    fn get_workspace_(&self, id: u64) -> Option<Workspace> {
        self.workspaces_.get(&id).cloned()
    }

    fn rename_workspace_(&mut self, id: u64, name: String) -> RpcResult<Workspace> {
        let workspace = self
            .workspaces_
            .get_mut(&id)
            .ok_or_else(|| RpcError::Service {
                status: Status::NotFound,
                message: format!("workspace {id} 不存在"),
            })?;
        workspace.name = name;
        Ok(workspace.clone())
    }

    fn delete_workspace_(&mut self, id: u64) -> RpcResult<bool> {
        if self
            .sessions_
            .values()
            .any(|session| session.workspace_id == id)
        {
            return Err(RpcError::Service {
                status: Status::BadRequest,
                message: format!("workspace {id} 还有 session"),
            });
        }
        Ok(self.workspaces_.remove(&id).is_some())
    }

    fn create_session_(&mut self, workspace_id: u64, title: String) -> RpcResult<Session> {
        if !self.workspaces_.contains_key(&workspace_id) {
            return Err(RpcError::Service {
                status: Status::NotFound,
                message: format!("workspace {workspace_id} 不存在"),
            });
        }
        let session = Session {
            id: self.next_id_(),
            workspace_id,
            title,
        };
        self.sessions_.insert(session.id, session.clone());
        Ok(session)
    }

    fn list_sessions_(&self, workspace_id: u64) -> Vec<Session> {
        self.sessions_
            .values()
            .filter(|session| session.workspace_id == workspace_id)
            .cloned()
            .collect()
    }

    fn get_session_(&self, id: u64) -> Option<Session> {
        self.sessions_.get(&id).cloned()
    }

    fn rename_session_(&mut self, id: u64, title: String) -> RpcResult<Session> {
        let session = self
            .sessions_
            .get_mut(&id)
            .ok_or_else(|| RpcError::Service {
                status: Status::NotFound,
                message: format!("session {id} 不存在"),
            })?;
        session.title = title;
        Ok(session.clone())
    }

    fn delete_session_(&mut self, id: u64) -> RpcResult<bool> {
        Ok(self.sessions_.remove(&id).is_some())
    }
}

/// 锁 store；中毒时转成 RPC 业务错误。
fn lock_store_<'a>(store: &'a Arc<Mutex<Store>>) -> RpcResult<MutexGuard<'a, Store>> {
    store.lock().map_err(|_| RpcError::Service {
        status: Status::InternalServerError,
        message: "store 锁中毒".to_string(),
    })
}

/// 工作区 service 的实现。
struct WorkspaceServiceImpl {
    store_: Arc<Mutex<Store>>,
}

impl WorkspaceServiceImpl {
    fn new_(store: Arc<Mutex<Store>>) -> Self {
        WorkspaceServiceImpl { store_: store }
    }
}

#[rpc(service_of(ApiV1))]
#[rpc(service_of(ApiV2))]
impl WorkspaceService for WorkspaceServiceImpl {
    fn create_workspace(
        &self,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>> {
        let result = lock_store_(&self.store_).map(|mut store| store.create_workspace_(name));
        ReadyAsync::<'_, '_, Workspace>::new(result)
    }

    fn list_workspaces(&self) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Workspace>>> {
        let result = lock_store_(&self.store_).map(|store| store.list_workspaces_());
        ReadyAsync::<'_, '_, Vec<Workspace>>::new(result)
    }

    fn get_workspace(
        &self,
        id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Workspace>>> {
        let result = lock_store_(&self.store_).map(|store| store.get_workspace_(id));
        ReadyAsync::<'_, '_, Option<Workspace>>::new(result)
    }

    fn rename_workspace(
        &self,
        id: u64,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>> {
        let result =
            lock_store_(&self.store_).and_then(|mut store| store.rename_workspace_(id, name));
        ReadyAsync::<'_, '_, Workspace>::new(result)
    }

    fn delete_workspace(&self, id: u64) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>> {
        let result = lock_store_(&self.store_).and_then(|mut store| store.delete_workspace_(id));
        ReadyAsync::<'_, '_, bool>::new(result)
    }
}

/// 会话 service 的实现。
struct SessionServiceImpl {
    store_: Arc<Mutex<Store>>,
}

impl SessionServiceImpl {
    fn new_(store: Arc<Mutex<Store>>) -> Self {
        SessionServiceImpl { store_: store }
    }
}

#[rpc(service_of(ApiV1))]
impl SessionService for SessionServiceImpl {
    fn create_session(
        &self,
        workspace_id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>> {
        let result = lock_store_(&self.store_)
            .and_then(|mut store| store.create_session_(workspace_id, title));
        ReadyAsync::<'_, '_, Session>::new(result)
    }

    fn list_sessions(
        &self,
        workspace_id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Session>>> {
        let result = lock_store_(&self.store_).map(|store| store.list_sessions_(workspace_id));
        ReadyAsync::<'_, '_, Vec<Session>>::new(result)
    }

    fn get_session(
        &self,
        id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Session>>> {
        let result = lock_store_(&self.store_).map(|store| store.get_session_(id));
        ReadyAsync::<'_, '_, Option<Session>>::new(result)
    }

    fn rename_session(
        &self,
        id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>> {
        let result =
            lock_store_(&self.store_).and_then(|mut store| store.rename_session_(id, title));
        ReadyAsync::<'_, '_, Session>::new(result)
    }

    fn delete_session(&self, id: u64) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>> {
        let result = lock_store_(&self.store_).and_then(|mut store| store.delete_session_(id));
        ReadyAsync::<'_, '_, bool>::new(result)
    }
}

/// 启动服务端：监听一个 UDS 连接，注册 `ApiV1` / `ApiV2`。
pub async fn serve(socket: &Path) -> Result<()> {
    if socket.exists() {
        std::fs::remove_file(socket)?;
    }
    let listener = UnixListener::bind(socket).await?;
    println!("服务端已就绪：{}", socket.display());

    let (stream, _) = listener.accept().await?;
    let conn = build_conn(stream, Role::Server).await?;
    let shared = Shared::new(conn, CoreAlloc);
    let mut binding = shared.bind_async(Dock::new(K_DOCK)).await?;

    let store = Arc::new(Mutex::new(Store::default()));

    // 服务端的组织完全由使用者完成：每个 interface 一个 `RpcRouter`，再用顶层 `Router`
    // 按 interface 前缀登记。宏只提供 service 的 dispatch 与路径。
    let router = Router::<SrvCfg, _>::new()
        .call(|ctx| {
            RpcRouter::<ApiV1>::new(ctx)
                .add_service::<WorkspaceServiceImpl>({
                    let store = store.clone();
                    move |_| WorkspaceServiceImpl::new_(store)
                })
                .add_service::<SessionServiceImpl>({
                    let store = store.clone();
                    move |_| SessionServiceImpl::new_(store)
                })
        })
        .call(|ctx| {
            RpcRouter::<ApiV2>::new(ctx)
                .add_service::<WorkspaceServiceImpl>(move |_| WorkspaceServiceImpl::new_(store))
        });
    let server = MptpServer::<SrvCfg, _>::new(router);

    server
        .serve_listener_async(&mut binding, K_LISTEN_RESERVE)
        .may_cancel_with(NonCancellableToken::new())
        .into_future()
        .await
        .map_err(|err| anyhow!("监听失败：{err}"))
}
