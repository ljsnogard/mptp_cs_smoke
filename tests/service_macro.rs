//! `rpc_svc_macro` 在 rpc_demo 同款 workspace / session 场景下的集成测试。
//!
//! 测试不建立真实连接；它验证：
//!
//! 1. 宏注入的 `SERVICE_PATH` 与手写 interface 路径能组合出正确 location；
//! 2. 宏生成的 owned body enum 能编码 / 解码；
//! 3. 客户端代理实现了两个 service trait；
//! 4. 服务端 dispatch 的签名与 body 能通过类型检查；
//! 5. 用户侧实现可以用 `gen_mcf2` 返回真正的 `TrMayCancel` future。
//!
//! # Integration tests for the workspace / session macro demo
//!
//! No real connection is opened. The tests check the injected service paths, the generated
//! body enum round trips, the client proxy impl, the serving dispatch, and that user-side
//! implementations can return real `TrMayCancel` futures via `gen_mcf2`.

#![feature(impl_trait_in_assoc_type)]

use core::{
    future::{Future, IntoFuture},
    pin::pin,
    task::{Context, Poll, Waker},
};

use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};
use abs_denco::{
    de::{TrDecodable, TrDecodableOwned},
    ser::TrEncodable,
};
use core_rpc_mptp_smux_v1::{
    RpcResult, TrRpcInterface,
    client::{ClientProxy, TrRpcClientConfig},
    serving::{RpcCallCtx, TrServingConfig},
};
use gen_mcf2::gen_may_cancel_future;
use mp_denco::{MpDecoder, MpEncoder};
use mptp_cs_smoke::{
    __rpc_service_SessionService, __rpc_service_WorkspaceService, ApiV1, ApiV2, Session,
    SessionService, Workspace, WorkspaceService, session_location, workspace_location,
};

/// 测试用的立即成功 future。
#[allow(clippy::needless_lifetimes)]
#[gen_may_cancel_future(Ready, pub(crate), new(pub(crate)))]
async fn ready_<'f, T, TyTok>(value: T, cancel: TyTok) -> RpcResult<T>
where
    T: 'f,
    TyTok: TrCancellationToken,
{
    let _ = cancel;
    Result::Ok(value)
}

/// 工作区 service 的测试实现：方法立即返回伪造数据。
struct MockWorkspaceService;

impl WorkspaceService for MockWorkspaceService {
    fn create_workspace(
        &self,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>> {
        ReadyAsync::<'_, '_, Workspace>::new(Workspace { id: 1u64, name })
    }

    fn list_workspaces(&self) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Workspace>>> {
        ReadyAsync::<'_, '_, Vec<Workspace>>::new(Vec::new())
    }

    fn get_workspace(
        &self,
        _id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Workspace>>> {
        ReadyAsync::<'_, '_, Option<Workspace>>::new(Option::None)
    }

    fn rename_workspace(
        &self,
        id: u64,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>> {
        ReadyAsync::<'_, '_, Workspace>::new(Workspace { id, name })
    }

    fn delete_workspace(
        &self,
        _id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>> {
        ReadyAsync::<'_, '_, bool>::new(true)
    }
}

/// 会话 service 的测试实现。
struct MockSessionService;

impl SessionService for MockSessionService {
    fn create_session(
        &self,
        workspace_id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>> {
        ReadyAsync::<'_, '_, Session>::new(Session {
            id: 1u64,
            workspace_id,
            title,
        })
    }

    fn list_sessions(
        &self,
        _workspace_id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Vec<Session>>> {
        ReadyAsync::<'_, '_, Vec<Session>>::new(Vec::new())
    }

    fn get_session(
        &self,
        _id: u64,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Option<Session>>> {
        ReadyAsync::<'_, '_, Option<Session>>::new(Option::None)
    }

    fn rename_session(
        &self,
        id: u64,
        title: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Session>> {
        ReadyAsync::<'_, '_, Session>::new(Session {
            id,
            workspace_id: 1u64,
            title,
        })
    }

    fn delete_session(&self, _id: u64) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<bool>> {
        ReadyAsync::<'_, '_, bool>::new(true)
    }
}

/// 用立即完成的执行器驱动纯内存 future。
fn block_on_<TyFut>(future: TyFut) -> TyFut::Output
where
    TyFut: Future,
{
    let mut cx = Context::from_waker(Waker::noop());
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => core::hint::spin_loop(),
        }
    }
}

/// 把值编码成一段内存字节。
fn encode_to_vec_<T>(value: &T) -> Vec<u8>
where
    T: ?Sized + TrEncodable,
{
    let mut storage = vec![0u8; 4096usize];
    let written = {
        let mut sink: &mut [u8] = storage.as_mut_slice();
        block_on_(
            value
                .encode_async(MpEncoder::new(&mut sink))
                .may_cancel_with(NonCancellableToken::new())
                .into_future(),
        )
        .expect("编码应当成功");
        4096usize - sink.len()
    };
    storage.truncate(written);
    storage
}

/// 从内存字节解出一个 owned 值。
fn decode_owned_<'de, T>(bytes: &'de [u8]) -> T
where
    T: TrDecodableOwned,
{
    let mut slice: &'de [u8] = bytes;
    block_on_(
        <T as TrDecodable<'de>>::decode_async(MpDecoder::new(&mut slice))
            .may_cancel_with(NonCancellableToken::new())
            .into_future(),
    )
    .expect("解码应当成功")
}

/// 测试宏注入的 service 路径与 interface 路径能组合出正确 location。
/// Test that injected service paths compose with interface paths.
///
/// - 手段：读取两个 mock 实现的 `SERVICE_PATH`，再用 `workspace_location` / `session_location` 拼接。
/// - 判断：路径分别等于 `workspace` / `session` 与 `/api/v1/workspace` / `/api/v2/session`。
///
/// - Means: read both injected constants and compose them with the interface paths.
/// - Verdict: they equal `workspace` / `session` and the expected full locations.
#[test]
fn service_paths_and_locations_() {
    assert_eq!(MockWorkspaceService::SERVICE_PATH, "workspace");
    assert_eq!(MockSessionService::SERVICE_PATH, "session");

    assert_eq!(
        workspace_location::<ApiV1, MockWorkspaceService>(),
        "/api/v1/workspace"
    );
    assert_eq!(
        session_location::<ApiV2, MockSessionService>(),
        "/api/v2/session"
    );
}

/// 测试 workspace body enum 的按值变体与 unit 变体。
/// Test workspace body-enum by-value and unit variants.
///
/// - 手段：编码 `Call::create_workspace` 与 `Call::list_workspaces`，再解回同一个 enum。
/// - 判断：解出的名字是 `alpha`，unit 变体仍然是 `list_workspaces`。
///
/// - Means: encode a by-value variant and a unit variant, then decode them back.
/// - Verdict: the name is `alpha` and the unit variant stays `list_workspaces`.
#[test]
fn workspace_body_enum_roundtrips_() {
    use __rpc_service_WorkspaceService::Call;

    let created = Call::create_workspace {
        name: "alpha".to_string(),
    };
    match decode_owned_::<Call>(&encode_to_vec_(&created)) {
        Call::create_workspace { name } => assert_eq!(name, "alpha"),
        _ => panic!("应当解出 create_workspace 变体"),
    }

    let listed = decode_owned_::<Call>(&encode_to_vec_(&Call::list_workspaces));
    assert!(
        matches!(listed, Call::list_workspaces),
        "应当解出 list_workspaces 变体"
    );
}

/// 测试 session body enum 的多字段变体。
/// Test the multi-field session body-enum variant.
///
/// - 手段：编码 `Call::create_session`，再解回。
/// - 判断：`workspace_id` 与 `title` 都保持不变。
///
/// - Means: encode `Call::create_session` and decode it back.
/// - Verdict: `workspace_id` and `title` are preserved.
#[test]
fn session_body_enum_roundtrips_() {
    use __rpc_service_SessionService::Call;

    let created = Call::create_session {
        workspace_id: 7u64,
        title: "first".to_string(),
    };
    match decode_owned_::<Call>(&encode_to_vec_(&created)) {
        Call::create_session {
            workspace_id,
            title,
        } => {
            assert_eq!(workspace_id, 7u64);
            assert_eq!(title, "first");
        }
        _ => panic!("应当解出 create_session 变体"),
    }
}

/// 编译期验证客户端代理实现了 workspace service。
/// Compile-time check that the client proxy implements the workspace service.
#[allow(dead_code)]
fn client_workspace_<'a, 'f, C, I>(
    proxy: &'f ClientProxy<'a, C, I>,
) -> impl TrMayCancel<'f, MayCancelOutput = RpcResult<Vec<Workspace>>> + 'f
where
    'a: 'f,
    C: TrRpcClientConfig + Send + Sync + 'static,
    <C as core_rpc_mptp_smux_v1::x_deps::abs_mptp::client::config::TrConfig>::SharedConn: Sync,
    I: TrRpcInterface + Send + Sync + 'static,
{
    let _ = proxy.create_workspace("alpha".to_string());
    proxy.list_workspaces()
}

/// 编译期验证客户端代理实现了 session service。
/// Compile-time check that the client proxy implements the session service.
#[allow(dead_code)]
fn client_session_<'a, 'f, C, I>(
    proxy: &'f ClientProxy<'a, C, I>,
) -> impl TrMayCancel<'f, MayCancelOutput = RpcResult<Vec<Session>>> + 'f
where
    'a: 'f,
    C: TrRpcClientConfig + Send + Sync + 'static,
    <C as core_rpc_mptp_smux_v1::x_deps::abs_mptp::client::config::TrConfig>::SharedConn: Sync,
    I: TrRpcInterface + Send + Sync + 'static,
{
    let _ = proxy.get_session(1u64);
    proxy.list_sessions(1u64)
}

/// 编译期验证 workspace dispatch 的签名与 body。
/// Compile-time check for the workspace dispatch signature and body.
#[allow(dead_code)]
fn dispatch_workspace_<'a, 'f, S, C>(
    service: &'f S,
    ctx: &'f mut RpcCallCtx<'a, C>,
) -> impl TrMayCancel<'f, MayCancelOutput = RpcResult<()>> + 'f
where
    'a: 'f,
    S: WorkspaceService,
    C: TrServingConfig,
{
    __rpc_service_WorkspaceService::dispatch_async(service, ctx)
}

/// 编译期验证 session dispatch 的签名与 body。
/// Compile-time check for the session dispatch signature and body.
#[allow(dead_code)]
fn dispatch_session_<'a, 'f, S, C>(
    service: &'f S,
    ctx: &'f mut RpcCallCtx<'a, C>,
) -> impl TrMayCancel<'f, MayCancelOutput = RpcResult<()>> + 'f
where
    'a: 'f,
    S: SessionService,
    C: TrServingConfig,
{
    __rpc_service_SessionService::dispatch_async(service, ctx)
}
