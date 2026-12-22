// CLI 层负责解析参数并驱动发送端、接收端流程。
mod cli;
mod client;
mod protocol;
mod server;
mod session;
mod transfer;
mod transport;

// 统一处理顶层错误，避免各模块重复设置进程退出行为。
fn main() {
    if let Err(error) = cli::run() {
        eprintln!("Error: {error}");
        std::process::exit(2);
    }
}
