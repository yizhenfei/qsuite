use qsuite_storage::config::AliyunAutoscalerConfig;
use qsuite_worker_proto::{GruBackendCapability, WorkerCapabilities, WorkerTargetAbi};
use serde::Serialize;

#[derive(Clone, Debug)]
pub struct VerifiedInstanceSpec {
    pub instance_type: String,
    pub vcpus: usize,
    pub safe_memory_mb: u64,
    pub capabilities: WorkerCapabilities,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DisabledInstanceSpec {
    pub instance_type: String,
    pub reason: String,
}

struct FamilySpec {
    mem_mb_per_vcpu: u64,
    os: &'static str,
    arch: &'static str,
    gru_backend: GruBackendCapability,
}

fn builtin_family_spec(family: &str) -> Option<FamilySpec> {
    use GruBackendCapability::{Cpu, Cuda};
    match family {
        "c6" | "c7" | "c7a" | "c8a" | "c8i" => Some(FamilySpec {
            mem_mb_per_vcpu: 2048,
            os: "linux",
            arch: "x86_64",
            gru_backend: Cpu,
        }),
        "c8y" => Some(FamilySpec {
            mem_mb_per_vcpu: 2048,
            os: "linux",
            arch: "aarch64",
            gru_backend: Cpu,
        }),
        "g6" | "g7" | "g7a" | "g8a" | "g8i" => Some(FamilySpec {
            mem_mb_per_vcpu: 4096,
            os: "linux",
            arch: "x86_64",
            gru_backend: Cpu,
        }),
        "r6" | "r7" | "r7a" | "r8a" | "r8i" => Some(FamilySpec {
            mem_mb_per_vcpu: 8192,
            os: "linux",
            arch: "x86_64",
            gru_backend: Cpu,
        }),
        "gn6i" | "gn6v" | "gn7i" | "gn7e" | "vgn6i" | "vgn7i" | "ebmgn7i" => Some(FamilySpec {
            mem_mb_per_vcpu: 4096,
            os: "linux",
            arch: "x86_64",
            gru_backend: Cuda,
        }),
        _ => None,
    }
}

fn parse_size_vcpus(size: &str) -> Option<usize> {
    match size {
        "medium" => Some(1),
        "large" => Some(2),
        "xlarge" => Some(4),
        _ => size
            .strip_suffix("xlarge")
            .and_then(|n| n.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .and_then(|n| n.checked_mul(4)),
    }
}

fn parse_target_abi(raw: &str) -> Option<WorkerTargetAbi> {
    let (os, arch) = raw.split_once('/')?;
    if os.is_empty() || arch.is_empty() {
        return None;
    }
    Some(WorkerTargetAbi::for_target(os, arch))
}

fn parse_gru_backend(raw: &str) -> Option<GruBackendCapability> {
    match raw.to_ascii_lowercase().as_str() {
        "cpu" => Some(GruBackendCapability::Cpu),
        "metal" => Some(GruBackendCapability::Metal),
        "cuda" => Some(GruBackendCapability::Cuda),
        _ => None,
    }
}

/// Resolve whitelisted instance types into verified specs or explicitly disabled specs.
/// Never falls back to first-letter guessing for unknown instance families.
pub fn resolve_instance_specs(
    config: &AliyunAutoscalerConfig,
) -> (Vec<VerifiedInstanceSpec>, Vec<DisabledInstanceSpec>) {
    let mut verified = Vec::new();
    let mut disabled = Vec::new();
    let image_abi = match config.image_target_abi.as_deref() {
        Some(raw) => match parse_target_abi(raw) {
            Some(abi) => Some(abi),
            None => {
                for ty in &config.instance_types {
                    disabled.push(DisabledInstanceSpec {
                        instance_type: ty.clone(),
                        reason: format!("invalid image_target_abi: {raw}"),
                    });
                }
                return (verified, disabled);
            }
        },
        None => None,
    };

    for ty in &config.instance_types {
        let lower = ty.to_ascii_lowercase();
        let mut parts = lower.split('.');
        let _prefix = parts.next();
        let family = parts.next().unwrap_or("");
        let size = parts.next().unwrap_or("");
        let builtin = builtin_family_spec(family);
        let ov = config.instance_specs.get(ty);

        let vcpus = ov.and_then(|o| o.vcpus).or_else(|| parse_size_vcpus(size));
        let Some(vcpus) = vcpus.filter(|&v| v > 0) else {
            disabled.push(DisabledInstanceSpec {
                instance_type: ty.clone(),
                reason: "unknown or zero vcpus".into(),
            });
            continue;
        };

        let total_mem_mb = ov.and_then(|o| o.memory_mb).or_else(|| {
            builtin
                .as_ref()
                .and_then(|b| (vcpus as u64).checked_mul(b.mem_mb_per_vcpu))
        });
        let Some(total_mem_mb) = total_mem_mb.filter(|&m| m > 0) else {
            disabled.push(DisabledInstanceSpec {
                instance_type: ty.clone(),
                reason: format!("unknown instance family '{family}' without explicit memory_mb"),
            });
            continue;
        };

        let hw_abi = if let Some(raw_abi) = ov.and_then(|o| o.target_abi.as_deref()) {
            let Some(parsed) = parse_target_abi(raw_abi) else {
                disabled.push(DisabledInstanceSpec {
                    instance_type: ty.clone(),
                    reason: format!("invalid target_abi override: {raw_abi}"),
                });
                continue;
            };
            Some(parsed)
        } else {
            builtin
                .as_ref()
                .map(|b| WorkerTargetAbi::for_target(b.os, b.arch))
        };
        let Some(hw_abi) = hw_abi else {
            disabled.push(DisabledInstanceSpec {
                instance_type: ty.clone(),
                reason: format!("unknown target_abi for family '{family}'"),
            });
            continue;
        };

        if let Some(ref img_abi) = image_abi
            && img_abi != &hw_abi
        {
            disabled.push(DisabledInstanceSpec {
                instance_type: ty.clone(),
                reason: format!(
                    "image_target_abi ({}/{}) conflicts with instance arch ({}/{})",
                    img_abi.os, img_abi.arch, hw_abi.os, hw_abi.arch
                ),
            });
            continue;
        }

        let gru_backend = if let Some(raw_gru) = ov.and_then(|o| o.gru_backend.as_deref()) {
            let Some(parsed) = parse_gru_backend(raw_gru) else {
                disabled.push(DisabledInstanceSpec {
                    instance_type: ty.clone(),
                    reason: format!("invalid gru_backend override: {raw_gru}"),
                });
                continue;
            };
            parsed
        } else if let Some(ref b) = builtin {
            b.gru_backend
        } else {
            GruBackendCapability::Cpu
        };

        let lightgbm_available = ov
            .and_then(|o| o.lightgbm_available)
            .or(config.image_lightgbm_available)
            .unwrap_or(true);
        let mut caps = WorkerCapabilities::new(lightgbm_available);
        caps.target_abi = hw_abi;
        caps.gru_backend = gru_backend;

        verified.push(VerifiedInstanceSpec {
            instance_type: ty.clone(),
            vcpus,
            safe_memory_mb: total_mem_mb * 4 / 5,
            capabilities: caps,
        });
    }
    (verified, disabled)
}
