use std::io::Result;

fn main() -> Result<()> {
    prost_build::Config::new()
        .bytes(["."])
        .compile_protos(&["./proto/s2c/s2c.proto"], &["proto/"])?;
    Ok(())
}
