//! 把 compio 的 Unix domain socket 接成 `smux_v1` 复用连接。

use std::{path::Path, time::Duration};

use anyhow::{Result, anyhow};
use buffex_compio_adapt::{BuffRead, BuffWrite, DefaultAllocConfig};
use compio::net::UnixStream;
use smux_v1::{
    connection::{DefaultConnCfg, MuxConnection},
    flow_ctrl::DefaultPolicy,
    handshake::{
        agent::{AcceptAllEntries, HandshakeAgent, HandshakeDelivery},
        opts::BasicOpts,
    },
};

/// 本端角色：决定握手时是 `listen` 还是 `invite`。
#[derive(Clone, Copy)]
pub enum Role {
    /// 服务端。
    Server,

    /// 客户端。
    Client,
}

/// socket 两端的设备适配器类型。
pub type Tx = BuffWrite<UnixStream>;
/// 读半边。
pub type Rx = BuffRead<UnixStream>;
/// 本示例使用的复用连接。
pub type Conn = MuxConnection<DefaultConnCfg<Tx, Rx>>;

/// socket 适配器两侧环的容量。
const K_SOCKET_CAP: usize = 64usize * 1024usize;

/// 客户端拨号重试次数与间隔。
const K_CONNECT_TRIES: usize = 50usize;
const K_CONNECT_PAUSE: Duration = Duration::from_millis(50u64);

/// 造适配器、握手，并建立 `smux_v1` 连接。
///
/// 必须在 compio runtime 内调用：适配器构造会启动后台泵，连接构造会把解复用循环
/// 投到当前的本地作用域上。
pub async fn build_conn(stream: UnixStream, role: Role) -> Result<Conn> {
    let (read_half, write_half) = stream.into_split();
    let rx = Rx::try_new(read_half, K_SOCKET_CAP, DefaultAllocConfig)
        .map_err(|err| anyhow!("造读半边失败：{err}"))?;
    let tx = Tx::try_new(write_half, K_SOCKET_CAP, DefaultAllocConfig)
        .map_err(|err| anyhow!("造写半边失败：{err}"))?;

    let opts = BasicOpts::default();
    let delivery: HandshakeDelivery<Tx, Rx> = match role {
        Role::Server => {
            HandshakeAgent::new(tx, rx)
                .listen_async(&opts, AcceptAllEntries)
                .await
        }
        Role::Client => {
            HandshakeAgent::new(tx, rx)
                .invite_async(&opts, AcceptAllEntries)
                .await
        }
    }
    .map_err(|err| anyhow!("握手失败：{err:?}"))?;

    let (delivery, config) = DefaultConnCfg::new(delivery, DefaultPolicy);
    Ok(MuxConnection::new(delivery, config))
}

/// 连上 UDS；服务端可能还没 bind 好，因此做有限次重试。
pub async fn connect(path: &Path) -> Result<UnixStream> {
    let mut last = None;
    for _ in 0..K_CONNECT_TRIES {
        match UnixStream::connect(path).await {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                last = Some(err);
                compio::time::sleep(K_CONNECT_PAUSE).await;
            }
        }
    }
    Err(anyhow!(
        "连不上 {}：{}",
        path.display(),
        last.map_or_else(|| "没有尝试过".to_string(), |err| err.to_string())
    ))
}
