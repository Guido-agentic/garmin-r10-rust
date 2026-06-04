fn main() {
    prost_build::compile_protos(&["proto/launch_monitor.proto"], &["proto/"])
        .unwrap_or_else(|e| panic!("Failed to compile protobuf: {}", e));
}
