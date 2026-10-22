//! `mptp_cs_smoke` 的协议层：workspace / session 两个 service 与两个 interface。
//!
//! 这里只写「客户端和服务端都同意什么」：业务类型、方法签名、路径。客户端代理、body
//! enum、服务端 dispatch 与 interface 契约由 `rpc_svc_macro` 生成；服务端如何组织
//! service 由 `server.rs` 显式调用 `Router` / `RpcRouter` 完成。
//!
//! # `mptp_cs_smoke`: the wire contract shared by the compio client and server
//!
//! This module declares the workspace / session business types, the two service traits and
//! the two interfaces. Generated code comes from `rpc_svc_macro`; service organization is
//! explicit user code in `server.rs`.

#![feature(impl_trait_in_assoc_type)]

use abs_cancel::TrMayCancel;
use rpc_core_v1::messaging::RpcResult;
use rpc_svc_macro::rpc;

/// 工作区。
#[derive(Clone, Debug, Eq, PartialEq, denco_macro::TrEncodable, denco_macro::TrDecodable)]
pub struct Workspace {
    /// 工作区 ID。
    pub id: u64,

    /// 工作区名称。
    pub name: String,
}

/// 会话。
#[derive(Clone, Debug, Eq, PartialEq, denco_macro::TrEncodable, denco_macro::TrDecodable)]
pub struct Session {
    /// 会话 ID。
    pub id: u64,

    /// 所属工作区 ID。
    pub workspace_id: u64,

    /// 会话标题。
    pub title: String,
}

/// 工作区 service。
///
/// 这里不要求 `Send + Sync`：示例使用 compio 的单线程本地运行时，worker 与服务实现都在
/// 同一线程上；强行要求 `Sync` 反而会把 compio 的共享连接排除在外。
#[rpc(service = "workspace")]
pub trait WorkspaceService {
    /// 创建。
    fn create_workspace(
        &self,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>>;

    /// 列出。
    fn list_workspaces(&self) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Workspace>>>;

    /// 查看。
    fn get_workspace(
        &self,
        id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Workspace>>>;

    /// 改名。
    fn rename_workspace(
        &self,
        id: u64,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>>;

    /// 删除。
    fn delete_workspace(&self, id: u64) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>>;
}

/// 会话 service。
#[rpc(service = "session")]
pub trait SessionService {
    /// 创建。
    fn create_session(
        &self,
        workspace_id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>>;

    /// 列出。
    fn list_sessions(
        &self,
        workspace_id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Session>>>;

    /// 查看。
    fn get_session(
        &self,
        id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Session>>>;

    /// 改名。
    fn rename_session(
        &self,
        id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>>;

    /// 删除。
    fn delete_session(&self, id: u64) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>>;
}

/// 第一版 interface：workspace + session。
#[rpc(path = "api/v1", services = [WorkspaceService, SessionService])]
pub struct ApiV1;

/// 第二版 interface：只包含 workspace，用来验证一个 server 注册多个 interface。
#[rpc(path = "api/v2", services = [WorkspaceService])]
pub struct ApiV2;
