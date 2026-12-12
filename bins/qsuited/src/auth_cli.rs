use argon2::{
    Argon2, PasswordHasher,
    password_hash::{SaltString, rand_core::OsRng},
};
use std::{error::Error, io};

#[derive(clap::Subcommand)]
pub enum Command {
    HashPassword {
        #[arg(long)]
        password_stdin: bool,
    },
}

pub fn run(Command::HashPassword { password_stdin }: Command) -> Result<(), Box<dyn Error>> {
    let password = if password_stdin {
        io::stdin().lines().next().transpose()?.unwrap_or_default()
    } else {
        let password = rpassword::prompt_password("Password: ")?;
        if password != rpassword::prompt_password("Confirm password: ")? {
            return Err("passwords do not match".into());
        }
        password
    };
    if password.is_empty() {
        return Err("password cannot be empty".into());
    }
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default().hash_password(password.as_bytes(), &salt)?;
    if password_stdin {
        println!("{hash}");
    } else {
        println!("[auth]\nusername = \"admin\"\npassword_hash = \"{hash}\"");
    }
    Ok(())
}
