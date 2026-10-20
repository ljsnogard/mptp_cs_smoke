//! 协议层与宏生成的编译 / 行为测试。
//!
//! 真实收发由同 crate 的 `server` / `client` 二进制通过 compio + UDS 覆盖；这里验证
//! interface 路径、两个 service 的 body enum 编解码，以及生成代码与用户实现的类型配合。
//!
//! # Protocol and generated-code tests
//!
//! The actual exchange is covered by the `server` / `client` binaries over compio + UDS.
//! These tests check interface paths, both body enums, and the generated impls.

use core::{
    future::{Future, IntoFuture},
    pin::pin,
    task::{Context, Poll, Waker},
};

use abs_cancel::{NonCancellableToken, TrMayCancel};
use abs_denco::{
    de::{TrDecodable, TrDecodableOwned},
    ser::TrEncodable,
};
use core_rpc_mptp_smux_v1::{
    TrRpcInterface,
    client::{ClientProxy, TrRpcClientConfig},
    serving::TrServingConfig,
};
use mp_denco::{MpDecoder, MpEncoder};
use mptp_cs_smoke::{
    __rpc_service_SessionService, __rpc_service_WorkspaceService, ApiV1, ApiV2, SessionService,
    WorkspaceService,
};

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

/// 测试 interface 宏注入两个 interface 的路径。
/// Test that the interface macro injects both interface paths.
///
/// - 手段：读取 `ApiV1::PATH` 与 `ApiV2::PATH`。
/// - 判断：分别为 `api/v1` 与 `api/v2`。
///
/// - Means: read both generated `PATH` constants.
/// - Verdict: they are `api/v1` and `api/v2`.
#[test]
fn interface_paths_() {
    assert_eq!(ApiV1::PATH, "api/v1");
    assert_eq!(ApiV2::PATH, "api/v2");
}

/// 测试 workspace body enum 的按值变体与 unit 变体。
/// Test workspace body-enum by-value and unit variants.
///
/// - 手段：编码 `Call::create_workspace` / `Call::list_workspaces` 再解回。
/// - 判断：字段 `name` 保持 `alpha`，unit 变体仍是 `list_workspaces`。
///
/// - Means: encode and decode a by-value variant and a unit variant.
/// - Verdict: `name` stays `alpha` and the unit variant stays `list_workspaces`.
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
    assert!(matches!(listed, Call::list_workspaces));
}

/// 测试 session body enum 的多字段变体。
/// Test the multi-field session body-enum variant.
///
/// - 手段：编码 `Call::create_session` 再解回。
/// - 判断：`workspace_id` 与 `title` 都保持不变。
///
/// - Means: encode and decode `Call::create_session`.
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

/// 编译期验证客户端代理实现了两个 service trait。
/// Compile-time check that the client proxy implements both service traits.
#[allow(dead_code)]
fn client_proxy_<'a, C, I>(proxy: &ClientProxy<'a, C, I>)
where
    C: TrRpcClientConfig + Send + Sync + 'static,
    I: TrRpcInterface + Send + Sync + 'static,
{
    let _ = proxy.create_workspace("alpha".to_string());
    let _ = proxy.list_sessions(1u64);
}

/// 编译期验证 `ApiV1` 的 worker 组包含两个 service。
/// Compile-time check that `ApiV1` has a two-service worker group.
#[allow(dead_code)]
fn workers_v1_<C, W, S>(workspace: W, session: S)
where
    C: TrServingConfig,
    W: WorkspaceService,
    S: SessionService,
{
    let mut workers = ApiV1::workers::<C, _, _>(workspace, session);
    let _ = workers.routes();
    let _ = workers.run_async();
}

/// 编译期验证 `ApiV2` 的 worker 组只包含 workspace。
/// Compile-time check that `ApiV2` only has a workspace worker.
#[allow(dead_code)]
fn workers_v2_<C, W>(workspace: W)
where
    C: TrServingConfig,
    W: WorkspaceService,
{
    let mut workers = ApiV2::workers::<C, _>(workspace);
    let _ = workers.routes();
    let _ = workers.run_async();
}
