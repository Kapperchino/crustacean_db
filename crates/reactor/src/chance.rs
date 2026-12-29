use std::{
    fs::File,
    io::{self, Read},
};

const ENTROPY: &str = "/dev/urandom";

pub fn seed_from_system() -> io::Result<()> {
    let mut seed = [0; 8];
    File::open(ENTROPY)?.read_exact(&mut seed)?;
    fastrand::seed(u64::from_ne_bytes(seed));
    Ok(())
}
