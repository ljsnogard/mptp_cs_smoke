//! 客户端：连上 UDS，通过宏生成的 `ClientProxy` 跑一轮 workspace / session CRUD。

use std::path::Path;

use abs_cancel::{NonCancellableToken, TrMayCancel};
use anyhow::{Result, ensure};
use mm_ptr::Shared;
use mptp_cs_smoke::{ApiV1, ApiV2, SessionService, WorkspaceService};
use mptp_smux::client::MptpClient;
use rpc_core_v1::{ClientConfig, client::TrRpcClientExt, x_deps::abs_mm::CoreAlloc};

use crate::conn::{Conn, Role, build_conn, connect};

/// 客户端配置。
type CliCfg = ClientConfig<Conn>;

/// 连上服务端并执行一轮调用。
pub async fn run(socket: &Path) -> Result<()> {
    let stream = connect(socket).await?;
    let conn = build_conn(stream, Role::Client).await?;
    let client = MptpClient::<CliCfg>::new(Shared::new(conn, CoreAlloc));
    let v1 = client.call::<ApiV1>();

    let workspace = v1
        .create_workspace("alpha".to_string())
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    println!("创建 workspace -> {workspace:?}");

    let workspaces = v1
        .list_workspaces()
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(workspaces.len() == 1usize, "应当只有一个 workspace");
    println!("列出 workspace -> {workspaces:?}");

    let renamed = v1
        .rename_workspace(workspace.id, "alpha-renamed".to_string())
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(renamed.name == "alpha-renamed", "workspace 改名未生效");
    println!("重命名 workspace -> {renamed:?}");

    let fetched = v1
        .get_workspace(workspace.id)
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(fetched.is_some(), "workspace 应当存在");
    println!("查看 workspace -> {fetched:?}");

    let session = v1
        .create_session(workspace.id, "first-session".to_string())
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    println!("创建 session -> {session:?}");

    let sessions = v1
        .list_sessions(workspace.id)
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(sessions.len() == 1usize, "应当只有一个 session");
    println!("列出 session -> {sessions:?}");

    let renamed = v1
        .rename_session(session.id, "first-renamed".to_string())
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(renamed.title == "first-renamed", "session 改名未生效");
    println!("重命名 session -> {renamed:?}");

    let fetched = v1
        .get_session(session.id)
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(fetched.is_some(), "session 应当存在");
    println!("查看 session -> {fetched:?}");

    ensure!(
        v1.delete_session(session.id)
            .may_cancel_with(NonCancellableToken::new())
            .await?,
        "session 应当被删除"
    );
    println!("删除 session -> ok");

    ensure!(
        v1.delete_workspace(workspace.id)
            .may_cancel_with(NonCancellableToken::new())
            .await?,
        "workspace 应当被删除"
    );
    println!("删除 workspace -> ok");

    let v2 = client.call::<ApiV2>();
    let rest = v2
        .list_workspaces()
        .may_cancel_with(NonCancellableToken::new())
        .await?;
    ensure!(rest.is_empty(), "删除之后不应再有 workspace");
    println!("通过 ApiV2 再列一次 workspace -> {rest:?}");

    Ok(())
}
