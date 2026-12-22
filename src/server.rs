// 兼容入口：监听器实现集中在 client 模块，这里重导出供服务端流程使用。
pub use crate::client::bind_listener;
