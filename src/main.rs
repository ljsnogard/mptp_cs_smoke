//! 入口：`server <socket>` 或 `client <socket>`。

#![feature(impl_trait_in_assoc_type)]

use std::{path::PathBuf, process::ExitCode};

mod client;
mod conn;
mod server;

#[compio::main]
async fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let (Some(role), Some(socket)) = (args.next(), args.next()) else {
        eprintln!("用法：mptp_cs_smoke <server|client> <unix-socket>");
        return ExitCode::from(2u8);
    };
    let socket = PathBuf::from(socket);

    let result = match role.as_str() {
        "server" => server::serve(&socket).await,
        "client" => client::run(&socket).await,
        other => {
            eprintln!("未知角色 `{other}`；只支持 server / client");
            return ExitCode::from(2u8);
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("运行失败：{err:?}");
            ExitCode::FAILURE
        }
    }
}
