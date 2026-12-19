use argon2::{
    Argon2, PasswordHasher,
    password_hash::{
        SaltString,
        rand_core::{OsRng, RngCore},
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use qsuite_storage::config::{ApiTokenConfig, ApiTokenRole};
use sha2::{Digest, Sha256};
use std::{error::Error, io};

#[derive(clap::Subcommand)]
pub enum Command {
    GenToken {
        #[arg(long)]
        name: String,
        #[arg(long, value_enum, default_value = "research")]
        role: TokenRoleArg,
    },
    HashPassword {
        #[arg(long)]
        password_stdin: bool,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum TokenRoleArg {
    Readonly,
    Research,
    Admin,
}

pub fn run(command: Command) -> Result<(), Box<dyn Error>> {
    match command {
        Command::HashPassword { password_stdin } => hash_password(password_stdin),
        Command::GenToken { name, role } => {
            if name.trim().is_empty() {
                return Err("token name cannot be blank".into());
            }
            let mut bytes = [0; 32];
            OsRng.try_fill_bytes(&mut bytes)?;
            let token = format!("qs_pat_{}", URL_SAFE_NO_PAD.encode(bytes));
            let config = ApiTokenConfig {
                name: name.trim().into(),
                role: match role {
                    TokenRoleArg::Readonly => ApiTokenRole::ReadOnly,
                    TokenRoleArg::Research => ApiTokenRole::Research,
                    TokenRoleArg::Admin => ApiTokenRole::Admin,
                },
                token_hash: format!("sha256:{:x}", Sha256::digest(token.as_bytes())),
                enabled: true,
            };
            println!(
                "API token (shown once): {token}\n\n[[auth.api_tokens]]\n{}",
                toml::to_string(&config)?
            );
            Ok(())
        }
    }
}

fn hash_password(password_stdin: bool) -> Result<(), Box<dyn Error>> {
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
