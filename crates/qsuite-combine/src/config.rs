use std::{fmt, str::FromStr};

use qsuite_lgbm::TrainParams;
use serde::{Deserialize, Serialize};

use crate::CombineError;

macro_rules! modes {
    ($name:ident { $($variant:ident => $label:literal),+ }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $($variant),+
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self {
                    $(Self::$variant => $label),+
                })
            }
        }

        impl FromStr for $name {
            type Err = CombineError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($label => Ok(Self::$variant),)+
                    _ => Err(CombineError::InvalidConfig(format!(
                        "invalid {} {value:?}", stringify!($name)
                    ))),
                }
            }
        }
    };
}

modes!(WindowMode { Rolling => "rolling", Expanding => "expanding" });
modes!(LabelMode { ExcessReturn => "excess_return", CsRank => "cs_rank" });
modes!(FeaturePreprocess { None => "none", CsZscore => "cs_zscore", CsRank => "cs_rank" });

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_horizon: usize,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    pub lgbm: TrainParams,
}

impl Default for CombineConfig {
    fn default() -> Self {
        Self {
            window_mode: WindowMode::Rolling,
            train_window: 240,
            valid_window: 40,
            retrain_every: 20,
            embargo_days: None,
            label_horizon: 5,
            label_mode: LabelMode::CsRank,
            preprocess: FeaturePreprocess::CsZscore,
            lgbm: TrainParams::default(),
        }
    }
}

impl CombineConfig {
    pub fn resolved_embargo(&self) -> usize {
        self.embargo_days
            .unwrap_or_else(|| self.label_horizon.saturating_add(1))
    }

    pub fn required_history_days(&self) -> usize {
        self.checked_history_days().unwrap_or(usize::MAX)
    }

    fn checked_history_days(&self) -> Option<usize> {
        let embargo = self.resolved_embargo();
        let history = self.train_window.checked_add(embargo)?;
        if self.valid_window == 0 {
            Some(history)
        } else {
            history.checked_add(self.valid_window)?.checked_add(embargo)
        }
    }

    pub fn validate(&self) -> Result<(), CombineError> {
        for (value, name) in [
            (self.train_window, "train_window"),
            (self.retrain_every, "retrain_every"),
            (self.label_horizon, "label_horizon"),
        ] {
            if value == 0 {
                return Err(CombineError::InvalidConfig(format!(
                    "{name} must be positive"
                )));
            }
        }
        if self.resolved_embargo() <= self.label_horizon {
            return Err(CombineError::InvalidConfig(
                "embargo_days must be at least label_horizon + 1".into(),
            ));
        }
        if self.checked_history_days().is_none() {
            return Err(CombineError::InvalidConfig(
                "required history exceeds the supported range".into(),
            ));
        }
        self.lgbm.validate()?;
        Ok(())
    }
}
