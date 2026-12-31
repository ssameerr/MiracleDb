use chrono::Datelike;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub mod clinical;
pub mod dicom;
pub mod fhir;
pub use fhir::{FhirResourceStore, Hl7Message, Observation};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Patient {
    pub id: String,
    pub name: String,
    pub dob: String,
    pub active: bool,
}

pub struct FhirStore {
    patients: std::collections::HashMap<String, Patient>,
}

impl FhirStore {
    pub fn new() -> Self {
        Self {
            patients: std::collections::HashMap::new(),
        }
    }

    pub fn add_patient(&mut self, p: Patient) {
        self.patients.insert(p.id.clone(), p);
    }

    pub fn get_patient(&self, id: &str) -> Option<&Patient> {
        self.patients.get(id)
    }

    // HIPAA Erase
    pub fn erase_patient(&mut self, id: &str) {
        self.patients.remove(id);
        // In reality, secure wipe from disk
    }

    /// Return HIPAA Safe Harbor de-identified copies of all stored patients.
    pub fn deidentify_all(&self) -> Vec<Patient> {
        self.patients.values().map(deidentify_patient).collect()
    }
}

/// Apply HIPAA Safe Harbor de-identification to a `Patient`:
/// - Replaces `id` with a deterministic pseudonymous SHA-256 prefix (`anon-<12 hex chars>`).
/// - Replaces `name` with `"REDACTED"`.
/// - Truncates `dob` (`YYYY-MM-DD`, `YYYY/MM/DD`, or `YYYY`) to birth year, or `"90+"`
///   when age relative to the current UTC year is >= 90.
pub fn deidentify_patient(patient: &Patient) -> Patient {
    let digest = Sha256::digest(patient.id.as_bytes());
    let anon_id = format!("anon-{}", &hex::encode(digest)[..12]);

    let dob_trimmed = patient.dob.trim();
    let deid_dob = if dob_trimmed == "90+" {
        "90+".to_string()
    } else if let Some(year_str) = dob_trimmed.split(['-', '/']).next() {
        if year_str.len() == 4 && year_str.bytes().all(|b| b.is_ascii_digit()) {
            let birth_year: i32 = year_str.parse().unwrap();
            let current_year = chrono::Utc::now().year();
            if current_year - birth_year >= 90 {
                "90+".to_string()
            } else {
                year_str.to_string()
            }
        } else {
            "UNKNOWN".to_string()
        }
    } else {
        "UNKNOWN".to_string()
    };

    Patient {
        id: anon_id,
        name: "REDACTED".to_string(),
        dob: deid_dob,
        active: patient.active,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deidentify_patient_deterministic_and_redacted() {
        let current_year = chrono::Utc::now().year();
        let birth_year = current_year - 35;
        let p = Patient {
            id: "patient-12345".to_string(),
            name: "Jane Doe".to_string(),
            dob: format!("{:04}-06-15", birth_year),
            active: true,
        };

        let d1 = deidentify_patient(&p);
        let d2 = deidentify_patient(&p);
        assert_eq!(d1.id, d2.id);
        assert!(d1.id.starts_with("anon-"));
        assert_eq!(d1.id.len(), 5 + 12);
        assert!(d1.id[5..].chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(d1.id, p.id);
        assert_eq!(d1.name, "REDACTED");
        assert_eq!(d1.dob, format!("{:04}", birth_year));
        assert!(d1.active);

        let other = Patient {
            id: "patient-67890".to_string(),
            ..p
        };
        assert_ne!(deidentify_patient(&other).id, d1.id);
    }

    #[test]
    fn test_deidentify_patient_dob_formats_and_90_plus_cap() {
        let current_year = chrono::Utc::now().year();

        let slash_dob = Patient {
            id: "p-slash".to_string(),
            name: "Alice".to_string(),
            dob: format!("{:04}/12/31", current_year - 40),
            active: true,
        };
        assert_eq!(
            deidentify_patient(&slash_dob).dob,
            format!("{:04}", current_year - 40)
        );

        let year_only = Patient {
            id: "p-year".to_string(),
            name: "Bob".to_string(),
            dob: format!("{:04}", current_year - 89),
            active: false,
        };
        assert_eq!(
            deidentify_patient(&year_only).dob,
            format!("{:04}", current_year - 89)
        );

        let exactly_90 = Patient {
            id: "p-90".to_string(),
            name: "Carol".to_string(),
            dob: format!("{:04}-01-01", current_year - 90),
            active: true,
        };
        assert_eq!(deidentify_patient(&exactly_90).dob, "90+");

        let over_90 = Patient {
            id: "p-105".to_string(),
            name: "Dave".to_string(),
            dob: format!("{:04}/03/04", current_year - 105),
            active: false,
        };
        assert_eq!(deidentify_patient(&over_90).dob, "90+");
    }

    #[test]
    fn test_fhir_store_deidentify_all() {
        let current_year = chrono::Utc::now().year();
        let mut store = FhirStore::new();
        store.add_patient(Patient {
            id: "p1".to_string(),
            name: "One".to_string(),
            dob: format!("{:04}-05-05", current_year - 25),
            active: true,
        });
        store.add_patient(Patient {
            id: "p2".to_string(),
            name: "Two".to_string(),
            dob: format!("{:04}-05-05", current_year - 95),
            active: false,
        });

        let deid = store.deidentify_all();
        assert_eq!(deid.len(), 2);
        assert!(deid.iter().all(|p| p.name == "REDACTED" && p.id.starts_with("anon-")));
        assert!(deid.iter().any(|p| p.dob == format!("{:04}", current_year - 25)));
        assert!(deid.iter().any(|p| p.dob == "90+"));
    }
}
