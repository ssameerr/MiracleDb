//! Patient matching (Soundex + Levenshtein) and clinical decision support (CDS) rules.

use super::Patient;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const NAME_SIMILARITY_WEIGHT: f64 = 0.50;
const SOUNDEX_MATCH_WEIGHT: f64 = 0.20;
const DOB_MATCH_WEIGHT: f64 = 0.30;
const DOB_YEAR_ONLY_FACTOR: f64 = 0.50;

/// A scored candidate match returned by [`match_patient_candidates`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PatientMatchCandidate {
    pub patient_id: String,
    pub score: f64,
    pub matched_fields: Vec<String>,
}

/// Core physiological and laboratory vital measurements for CDS evaluation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VitalSigns {
    pub systolic_bp: Option<f64>,
    pub diastolic_bp: Option<f64>,
    pub heart_rate: Option<f64>,
    pub spo2_pct: Option<f64>,
    pub hba1c_pct: Option<f64>,
    pub egfr: Option<f64>,
}

/// An actionable alert emitted by [`evaluate_cds_rules`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClinicalAlert {
    pub code: String,
    pub severity: String,
    pub category: String,
    pub message: String,
    pub recommendation: String,
}

/// Clinical snapshot for a patient evaluated by CDS rules.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PatientClinicalProfile {
    pub patient_id: String,
    pub vitals: VitalSigns,
    pub allergies: Vec<String>,
    pub medications: Vec<String>,
}

/// Compute the classic 4-character American Soundex code for `s`.
///
/// Non-ASCII-alphabetic characters are ignored. Returns an empty string if `s`
/// contains no ASCII letters.
pub fn soundex(s: &str) -> String {
    let mut letters = s
        .bytes()
        .filter(|b| b.is_ascii_alphabetic())
        .map(|b| b.to_ascii_uppercase());

    let Some(first) = letters.next() else {
        return String::new();
    };

    let mut code = String::with_capacity(4);
    code.push(first as char);

    let mut prev_digit = soundex_digit(first);

    for b in letters {
        if code.len() == 4 {
            break;
        }
        match b {
            // H and W do not separate identical Soundex digits in American Soundex.
            b'H' | b'W' => {}
            // Vowels and Y separate identical digits so subsequent matching consonants encode.
            b'A' | b'E' | b'I' | b'O' | b'U' | b'Y' => {
                prev_digit = None;
            }
            _ => {
                let digit = soundex_digit(b);
                if digit.is_some() && digit != prev_digit {
                    code.push(digit.unwrap());
                }
                prev_digit = digit;
            }
        }
    }

    while code.len() < 4 {
        code.push('0');
    }

    code
}

fn soundex_digit(b: u8) -> Option<char> {
    match b {
        b'B' | b'F' | b'P' | b'V' => Some('1'),
        b'C' | b'G' | b'J' | b'K' | b'Q' | b'S' | b'X' | b'Z' => Some('2'),
        b'D' | b'T' => Some('3'),
        b'L' => Some('4'),
        b'M' | b'N' => Some('5'),
        b'R' => Some('6'),
        _ => None,
    }
}

/// Compute normalized Levenshtein similarity in `[0.0, 1.0]`.
///
/// Returns `1.0` for identical strings (including two empty strings) and `0.0`
/// when every character must be changed.
pub fn levenshtein_similarity(a: &str, b: &str) -> f64 {
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();

    if a_chars.is_empty() && b_chars.is_empty() {
        return 1.0;
    }

    let max_len = a_chars.len().max(b_chars.len());
    let (short, long) = if a_chars.len() <= b_chars.len() {
        (&a_chars, &b_chars)
    } else {
        (&b_chars, &a_chars)
    };

    let mut prev: Vec<usize> = (0..=short.len()).collect();
    let mut curr: Vec<usize> = vec![0; short.len() + 1];

    for (i, &lc) in long.iter().enumerate() {
        curr[0] = i + 1;
        for (j, &sc) in short.iter().enumerate() {
            let cost = usize::from(lc != sc);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }

    let dist = prev[short.len()];
    (1.0 - (dist as f64 / max_len as f64)).clamp(0.0, 1.0)
}

fn normalize_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut prev_space = true;

    for ch in name.chars() {
        if ch.is_alphanumeric() {
            for lc in ch.to_lowercase() {
                out.push(lc);
            }
            prev_space = false;
        } else if ch.is_whitespace() && !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }

    if out.ends_with(' ') {
        out.pop();
    }
    out
}

fn normalize_dob(dob: &str) -> String {
    dob.trim().replace('/', "-")
}

fn extract_birth_year(dob: &str) -> Option<&str> {
    let trimmed = dob.trim();
    let year = trimmed.split(['-', '/']).next()?;
    if year.len() == 4 && year.bytes().all(|b| b.is_ascii_digit()) {
        Some(year)
    } else {
        None
    }
}

fn compute_soundex_score(norm_query: &str, norm_candidate: &str) -> f64 {
    let q_full = soundex(norm_query);
    let c_full = soundex(norm_candidate);
    if !q_full.is_empty() && q_full == c_full {
        return 1.0;
    }

    let q_tokens: Vec<String> = norm_query
        .split_whitespace()
        .map(soundex)
        .filter(|s| !s.is_empty())
        .collect();
    let c_tokens: Vec<String> = norm_candidate
        .split_whitespace()
        .map(soundex)
        .filter(|s| !s.is_empty())
        .collect();

    if q_tokens.is_empty() || c_tokens.is_empty() {
        return 0.0;
    }

    let mut remaining = c_tokens.clone();
    let mut matched = 0usize;
    for qt in &q_tokens {
        if let Some(pos) = remaining.iter().position(|ct| ct == qt) {
            matched += 1;
            remaining.swap_remove(pos);
        }
    }

    let denom = q_tokens.len().max(c_tokens.len());
    matched as f64 / denom as f64
}

/// Match `query` against `population` using weighted normalized name similarity,
/// American Soundex matching, and exact/birth-year DOB matching.
///
/// Only candidates with `score >= min_score` are returned, sorted descending by score
/// (with `patient_id` ascending as a deterministic tie-breaker).
pub fn match_patient_candidates(
    query: &Patient,
    population: &[Patient],
    min_score: f64,
) -> Vec<PatientMatchCandidate> {
    let norm_q_name = normalize_name(&query.name);
    let norm_q_dob = normalize_dob(&query.dob);
    let q_year = extract_birth_year(&norm_q_dob);

    let mut candidates = Vec::new();

    for candidate in population {
        let norm_c_name = normalize_name(&candidate.name);
        let norm_c_dob = normalize_dob(&candidate.dob);
        let c_year = extract_birth_year(&norm_c_dob);

        let mut matched_fields = Vec::new();

        let name_sim = if norm_q_name.is_empty() || norm_c_name.is_empty() {
            0.0
        } else {
            levenshtein_similarity(&norm_q_name, &norm_c_name)
        };
        if !norm_q_name.is_empty() && norm_q_name == norm_c_name {
            matched_fields.push("name_exact".to_string());
        } else if name_sim >= 0.70 {
            matched_fields.push("name_fuzzy".to_string());
        }

        let soundex_score = compute_soundex_score(&norm_q_name, &norm_c_name);
        if soundex_score > 0.0 {
            matched_fields.push("name_soundex".to_string());
        }

        let dob_score = if !norm_q_dob.is_empty() && norm_q_dob == norm_c_dob {
            matched_fields.push("dob_exact".to_string());
            1.0
        } else if q_year.is_some() && q_year == c_year {
            matched_fields.push("dob_year".to_string());
            DOB_YEAR_ONLY_FACTOR
        } else {
            0.0
        };

        let score = (NAME_SIMILARITY_WEIGHT * name_sim
            + SOUNDEX_MATCH_WEIGHT * soundex_score
            + DOB_MATCH_WEIGHT * dob_score)
            .clamp(0.0, 1.0);

        if score >= min_score {
            candidates.push(PatientMatchCandidate {
                patient_id: candidate.id.clone(),
                score,
                matched_fields,
            });
        }
    }

    candidates.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.patient_id.cmp(&b.patient_id))
    });

    candidates
}

struct AllergyClassRule {
    class_name: &'static str,
    triggers: &'static [&'static str],
    members: &'static [&'static str],
}

const ALLERGY_CLASS_RULES: &[AllergyClassRule] = &[
    AllergyClassRule {
        class_name: "penicillin",
        triggers: &["penicillin", "penicillins"],
        members: &[
            "penicillin",
            "amoxicillin",
            "ampicillin",
            "piperacillin",
            "dicloxacillin",
            "nafcillin",
            "oxacillin",
            "augmentin",
            "unasyn",
            "zosyn",
        ],
    },
    AllergyClassRule {
        class_name: "nsaid",
        triggers: &["nsaid", "nsaids", "nonsteroidal"],
        members: &[
            "ibuprofen",
            "naproxen",
            "ketorolac",
            "diclofenac",
            "meloxicam",
            "indomethacin",
            "celecoxib",
            "aspirin",
        ],
    },
    AllergyClassRule {
        class_name: "sulfonamide",
        triggers: &["sulfa", "sulfonamide", "sulfonamides"],
        members: &[
            "sulfamethoxazole",
            "bactrim",
            "septra",
            "sulfasalazine",
            "sulfadiazine",
        ],
    },
    AllergyClassRule {
        class_name: "cephalosporin",
        triggers: &["cephalosporin", "cephalosporins"],
        members: &[
            "cephalexin",
            "ceftriaxone",
            "cefazolin",
            "cefuroxime",
            "cefepime",
            "cefdinir",
        ],
    },
    AllergyClassRule {
        class_name: "fluoroquinolone",
        triggers: &["fluoroquinolone", "fluoroquinolones", "quinolone"],
        members: &["ciprofloxacin", "levofloxacin", "moxifloxacin", "ofloxacin"],
    },
    AllergyClassRule {
        class_name: "opioid",
        triggers: &["opioid", "opioids", "opiate"],
        members: &[
            "morphine",
            "oxycodone",
            "hydrocodone",
            "hydromorphone",
            "fentanyl",
            "codeine",
            "tramadol",
        ],
    },
    AllergyClassRule {
        class_name: "statin",
        triggers: &["statin", "statins"],
        members: &[
            "atorvastatin",
            "simvastatin",
            "rosuvastatin",
            "pravastatin",
            "lovastatin",
        ],
    },
    AllergyClassRule {
        class_name: "ace_inhibitor",
        triggers: &["ace inhibitor", "acei"],
        members: &[
            "lisinopril",
            "enalapril",
            "ramipril",
            "benazepril",
            "captopril",
            "quinapril",
        ],
    },
];

struct DrugInteractionRule {
    code: &'static str,
    severity: &'static str,
    drug_a: &'static str,
    drug_b: &'static str,
    message: &'static str,
    recommendation: &'static str,
}

const DRUG_INTERACTION_RULES: &[DrugInteractionRule] = &[
    DrugInteractionRule {
        code: "DDI_WARFARIN_ASPIRIN",
        severity: "critical",
        drug_a: "warfarin",
        drug_b: "aspirin",
        message: "Concurrent warfarin and aspirin significantly increases major bleeding risk.",
        recommendation: "Reassess dual antithrombotic indication; monitor INR closely and consider gastroprotection.",
    },
    DrugInteractionRule {
        code: "DDI_WARFARIN_NSAID",
        severity: "critical",
        drug_a: "warfarin",
        drug_b: "ibuprofen",
        message: "Concurrent warfarin and ibuprofen substantially elevates GI and systemic bleeding risk.",
        recommendation: "Avoid NSAID co-administration with warfarin; consider acetaminophen or alternative analgesia.",
    },
    DrugInteractionRule {
        code: "DDI_WARFARIN_NSAID",
        severity: "critical",
        drug_a: "warfarin",
        drug_b: "naproxen",
        message: "Concurrent warfarin and naproxen substantially elevates GI and systemic bleeding risk.",
        recommendation: "Avoid NSAID co-administration with warfarin; consider acetaminophen or alternative analgesia.",
    },
    DrugInteractionRule {
        code: "DDI_ACEI_KSPARING",
        severity: "high",
        drug_a: "lisinopril",
        drug_b: "spironolactone",
        message: "Concurrent lisinopril and spironolactone increases risk of severe hyperkalemia.",
        recommendation: "Monitor serum potassium and renal function closely; avoid or adjust doses if hyperkalemia develops.",
    },
    DrugInteractionRule {
        code: "DDI_SIMVASTATIN_CLARITHROMYCIN",
        severity: "critical",
        drug_a: "simvastatin",
        drug_b: "clarithromycin",
        message: "Clarithromycin strongly inhibits CYP3A4 metabolism of simvastatin, raising rhabdomyolysis risk.",
        recommendation: "Contraindicated combination; suspend simvastatin during clarithromycin therapy or select azithromycin.",
    },
    DrugInteractionRule {
        code: "DDI_STATIN_MACROLIDE",
        severity: "high",
        drug_a: "atorvastatin",
        drug_b: "clarithromycin",
        message: "Clarithromycin increases atorvastatin exposure and risk of myopathy or rhabdomyolysis.",
        recommendation: "Limit atorvastatin dose, monitor for muscle symptoms, or use a non-interacting antibiotic.",
    },
    DrugInteractionRule {
        code: "DDI_METHOTREXATE_NSAID",
        severity: "high",
        drug_a: "methotrexate",
        drug_b: "ibuprofen",
        message: "Ibuprofen may reduce renal clearance of methotrexate, increasing toxicity risk.",
        recommendation: "Avoid concurrent NSAIDs or monitor CBC, renal, and hepatic panels closely.",
    },
    DrugInteractionRule {
        code: "DDI_METHOTREXATE_NSAID",
        severity: "high",
        drug_a: "methotrexate",
        drug_b: "naproxen",
        message: "Naproxen may reduce renal clearance of methotrexate, increasing toxicity risk.",
        recommendation: "Avoid concurrent NSAIDs or monitor CBC, renal, and hepatic panels closely.",
    },
    DrugInteractionRule {
        code: "DDI_NITRATE_PDE5",
        severity: "critical",
        drug_a: "sildenafil",
        drug_b: "nitroglycerin",
        message: "Concurrent sildenafil and nitroglycerin can cause profound, life-threatening hypotension.",
        recommendation: "Contraindicated; discontinue one agent and manage angina without nitrates within 24 hours of sildenafil.",
    },
];

fn normalize_term(s: &str) -> String {
    s.trim().to_ascii_lowercase()
}

fn contains_term(text: &str, term: &str) -> bool {
    if text.is_empty() || term.is_empty() {
        return false;
    }
    if text == term {
        return true;
    }
    if term.contains(' ') {
        return text.contains(term);
    }
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| tok == term)
}

/// Evaluate vitals, labs, allergy cross-reactivity, and drug-drug interaction rules
/// against a [`PatientClinicalProfile`].
pub fn evaluate_cds_rules(profile: &PatientClinicalProfile) -> Vec<ClinicalAlert> {
    let mut alerts = Vec::new();
    let v = &profile.vitals;

    // Blood pressure rules (mutually exclusive: crisis supersedes stage 2 HTN).
    let is_crisis = v.systolic_bp.is_some_and(|s| s >= 180.0)
        || v.diastolic_bp.is_some_and(|d| d >= 120.0);
    let is_stage2 = v.systolic_bp.is_some_and(|s| s >= 140.0)
        || v.diastolic_bp.is_some_and(|d| d >= 90.0);

    if is_crisis {
        alerts.push(ClinicalAlert {
            code: "BP_HYPERTENSIVE_CRISIS".to_string(),
            severity: "critical".to_string(),
            category: "vitals".to_string(),
            message: format!(
                "Hypertensive crisis detected (BP {}/{} mmHg).",
                v.systolic_bp
                    .map_or_else(|| "?".to_string(), |s| format!("{s:.0}")),
                v.diastolic_bp
                    .map_or_else(|| "?".to_string(), |d| format!("{d:.0}")),
            ),
            recommendation: "Urgent clinical evaluation for end-organ damage and controlled BP lowering.".to_string(),
        });
    } else if is_stage2 {
        alerts.push(ClinicalAlert {
            code: "BP_STAGE2_HTN".to_string(),
            severity: "high".to_string(),
            category: "vitals".to_string(),
            message: format!(
                "Stage 2 hypertension detected (BP {}/{} mmHg).",
                v.systolic_bp
                    .map_or_else(|| "?".to_string(), |s| format!("{s:.0}")),
                v.diastolic_bp
                    .map_or_else(|| "?".to_string(), |d| format!("{d:.0}")),
            ),
            recommendation: "Confirm repeat reading and initiate or intensify antihypertensive therapy.".to_string(),
        });
    }

    // Oxygen saturation.
    if let Some(spo2) = v.spo2_pct {
        if spo2 < 92.0 {
            alerts.push(ClinicalAlert {
                code: "SPO2_HYPOXEMIA".to_string(),
                severity: "critical".to_string(),
                category: "vitals".to_string(),
                message: format!("Hypoxemia detected (SpO2 {spo2:.1}%)."),
                recommendation: "Assess airway and oxygenation immediately; administer supplemental oxygen as indicated.".to_string(),
            });
        }
    }

    // Heart rate.
    if let Some(hr) = v.heart_rate {
        if hr > 100.0 {
            alerts.push(ClinicalAlert {
                code: "HR_TACHYCARDIA".to_string(),
                severity: if hr > 130.0 { "high" } else { "moderate" }.to_string(),
                category: "vitals".to_string(),
                message: format!("Tachycardia detected (HR {hr:.0} bpm)."),
                recommendation: "Evaluate for fever, dehydration, pain, hypoxemia, or tachyarrhythmia; obtain ECG if persistent.".to_string(),
            });
        } else if hr < 50.0 {
            alerts.push(ClinicalAlert {
                code: "HR_BRADYCARDIA".to_string(),
                severity: if hr < 40.0 { "critical" } else { "high" }.to_string(),
                category: "vitals".to_string(),
                message: format!("Bradycardia detected (HR {hr:.0} bpm)."),
                recommendation: "Assess hemodynamic stability, obtain ECG, and review rate-slowing medications.".to_string(),
            });
        }
    }

    // Glycemic control.
    if let Some(hba1c) = v.hba1c_pct {
        if hba1c >= 9.0 {
            alerts.push(ClinicalAlert {
                code: "LAB_POOR_GLYCEMIC_CONTROL".to_string(),
                severity: "high".to_string(),
                category: "lab".to_string(),
                message: format!("Poor glycemic control detected (HbA1c {hba1c:.1}%)."),
                recommendation: "Review medication adherence, intensify diabetes regimen, and arrange close follow-up.".to_string(),
            });
        }
    }

    // Renal function.
    if let Some(egfr) = v.egfr {
        if egfr < 45.0 {
            alerts.push(ClinicalAlert {
                code: "LAB_CKD_REDUCED_EGFR".to_string(),
                severity: if egfr < 30.0 { "critical" } else { "high" }.to_string(),
                category: "lab".to_string(),
                message: format!(
                    "Reduced kidney function detected (eGFR {egfr:.0} mL/min/1.73m2, CKD stage 3b/4+)."
                ),
                recommendation: "Avoid nephrotoxins, adjust renally cleared drug doses, and consider nephrology referral.".to_string(),
            });
        }
    }

    let allergies_norm: Vec<String> = profile
        .allergies
        .iter()
        .map(|a| normalize_term(a))
        .filter(|a| !a.is_empty())
        .collect();
    let meds_norm: Vec<String> = profile
        .medications
        .iter()
        .map(|m| normalize_term(m))
        .filter(|m| !m.is_empty())
        .collect();

    // Allergy direct and class cross-reactivity conflicts.
    let mut emitted_allergy_pairs: HashSet<(String, String)> = HashSet::new();
    for allergy in &allergies_norm {
        for med in &meds_norm {
            if contains_term(med, allergy) {
                let key = (allergy.clone(), med.clone());
                if emitted_allergy_pairs.insert(key) {
                    alerts.push(ClinicalAlert {
                        code: "ALLERGY_DIRECT_CONFLICT".to_string(),
                        severity: "critical".to_string(),
                        category: "allergy".to_string(),
                        message: format!(
                            "Active medication '{med}' directly conflicts with documented allergy '{allergy}'."
                        ),
                        recommendation: format!(
                            "Hold '{med}' and substitute a non-cross-reactive alternative after verifying allergy history."
                        ),
                    });
                }
                continue;
            }

            for rule in ALLERGY_CLASS_RULES {
                let allergy_matches_class = rule
                    .triggers
                    .iter()
                    .any(|t| contains_term(allergy, t))
                    || rule.members.iter().any(|m| contains_term(allergy, m));
                let med_in_class = rule.members.iter().any(|m| contains_term(med, m));

                if allergy_matches_class && med_in_class {
                    let key = (allergy.clone(), med.clone());
                    if emitted_allergy_pairs.insert(key) {
                        alerts.push(ClinicalAlert {
                            code: "ALLERGY_CLASS_CONFLICT".to_string(),
                            severity: "critical".to_string(),
                            category: "allergy".to_string(),
                            message: format!(
                                "Medication '{med}' belongs to the '{}' class and cross-reacts with documented allergy '{allergy}'.",
                                rule.class_name
                            ),
                            recommendation: format!(
                                "Avoid '{med}' and choose a therapy outside the '{}' class or consult allergy/pharmacy.",
                                rule.class_name
                            ),
                        });
                    }
                    break;
                }
            }
        }
    }

    // Drug-drug interaction checks.
    let mut emitted_ddi_keys: HashSet<(&'static str, &'static str, &'static str)> = HashSet::new();
    for rule in DRUG_INTERACTION_RULES {
        let has_a = meds_norm.iter().any(|m| contains_term(m, rule.drug_a));
        let has_b = meds_norm.iter().any(|m| contains_term(m, rule.drug_b));
        if has_a && has_b && emitted_ddi_keys.insert((rule.code, rule.drug_a, rule.drug_b)) {
            alerts.push(ClinicalAlert {
                code: rule.code.to_string(),
                severity: rule.severity.to_string(),
                category: "drug_interaction".to_string(),
                message: rule.message.to_string(),
                recommendation: rule.recommendation.to_string(),
            });
        }
    }

    alerts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patient(id: &str, name: &str, dob: &str) -> Patient {
        Patient {
            id: id.to_string(),
            name: name.to_string(),
            dob: dob.to_string(),
            active: true,
        }
    }

    #[test]
    fn test_soundex_classic_vectors() {
        assert_eq!(soundex("Robert"), "R163");
        assert_eq!(soundex("Rupert"), "R163");
        assert_eq!(soundex("Rubin"), "R150");
        assert_eq!(soundex("Ashcraft"), "A261");
        assert_eq!(soundex("Ashcroft"), "A261");
        assert_eq!(soundex("Tymczak"), "T522");
        assert_eq!(soundex("Pfister"), "P236");
        assert_eq!(soundex("Honeyman"), "H555");
        assert_eq!(soundex("Jackson"), "J250");
        assert_eq!(soundex("Smith"), "S530");
        assert_eq!(soundex("Smythe"), "S530");
        assert_eq!(soundex("O'Connor"), "O256");
        assert_eq!(soundex("1234!"), "");
        assert_eq!(soundex(""), "");
    }

    #[test]
    fn test_levenshtein_similarity() {
        assert!((levenshtein_similarity("", "") - 1.0).abs() < 1e-9);
        assert!((levenshtein_similarity("alice", "alice") - 1.0).abs() < 1e-9);
        assert!((levenshtein_similarity("abc", "xyz") - 0.0).abs() < 1e-9);
        assert!((levenshtein_similarity("kitten", "sitting") - (4.0 / 7.0)).abs() < 1e-9);
        assert!((levenshtein_similarity("", "abc") - 0.0).abs() < 1e-9);
    }

    #[test]
    fn test_match_patient_candidates_exact_and_fuzzy_ranking() {
        let query = patient("q", "John Smith", "1985-04-12");
        let population = vec![
            patient("p-diff", "Maria Garcia", "1992-11-03"),
            patient("p-exact", "John Smith", "1985-04-12"),
            patient("p-fuzzy-year", "Jon Smyth", "1985-09-30"),
            patient("p-fuzzy-exact-dob", "Jon Smyth", "1985/04/12"),
            patient("p-name-only", "John Smith", "1970-01-01"),
        ];

        let results = match_patient_candidates(&query, &population, 0.50);
        let ids: Vec<&str> = results.iter().map(|c| c.patient_id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["p-exact", "p-fuzzy-exact-dob", "p-fuzzy-year", "p-name-only"]
        );

        assert!((results[0].score - 1.0).abs() < 1e-9);
        assert!(results[0].matched_fields.contains(&"name_exact".to_string()));
        assert!(results[0].matched_fields.contains(&"name_soundex".to_string()));
        assert!(results[0].matched_fields.contains(&"dob_exact".to_string()));

        assert!(results[1].score > results[2].score);
        assert!(results[1].matched_fields.contains(&"name_fuzzy".to_string()));
        assert!(results[1].matched_fields.contains(&"name_soundex".to_string()));
        assert!(results[1].matched_fields.contains(&"dob_exact".to_string()));

        assert!(results[2].matched_fields.contains(&"dob_year".to_string()));
        assert!(!results[2].matched_fields.contains(&"dob_exact".to_string()));
        assert!(!results[3].matched_fields.contains(&"dob_year".to_string()));
    }

    #[test]
    fn test_cds_normal_profile_no_alerts() {
        let profile = PatientClinicalProfile {
            patient_id: "p-ok".to_string(),
            vitals: VitalSigns {
                systolic_bp: Some(118.0),
                diastolic_bp: Some(76.0),
                heart_rate: Some(72.0),
                spo2_pct: Some(98.0),
                hba1c_pct: Some(5.4),
                egfr: Some(92.0),
            },
            allergies: vec!["penicillin".to_string()],
            medications: vec!["metformin".to_string(), "lisinopril".to_string()],
        };

        assert!(evaluate_cds_rules(&profile).is_empty());
    }

    #[test]
    fn test_cds_hypertensive_crisis_and_stage2_htn() {
        let crisis = PatientClinicalProfile {
            patient_id: "p-crisis".to_string(),
            vitals: VitalSigns {
                systolic_bp: Some(186.0),
                diastolic_bp: Some(122.0),
                ..Default::default()
            },
            ..Default::default()
        };
        let crisis_alerts = evaluate_cds_rules(&crisis);
        assert_eq!(crisis_alerts.len(), 1);
        assert_eq!(crisis_alerts[0].code, "BP_HYPERTENSIVE_CRISIS");
        assert_eq!(crisis_alerts[0].severity, "critical");

        let stage2 = PatientClinicalProfile {
            patient_id: "p-htn2".to_string(),
            vitals: VitalSigns {
                systolic_bp: Some(148.0),
                diastolic_bp: Some(92.0),
                ..Default::default()
            },
            ..Default::default()
        };
        let stage2_alerts = evaluate_cds_rules(&stage2);
        assert_eq!(stage2_alerts.len(), 1);
        assert_eq!(stage2_alerts[0].code, "BP_STAGE2_HTN");
        assert_eq!(stage2_alerts[0].severity, "high");
    }

    #[test]
    fn test_cds_vitals_and_labs_alerts() {
        let profile = PatientClinicalProfile {
            patient_id: "p-multi".to_string(),
            vitals: VitalSigns {
                systolic_bp: Some(125.0),
                diastolic_bp: Some(80.0),
                heart_rate: Some(115.0),
                spo2_pct: Some(89.0),
                hba1c_pct: Some(9.6),
                egfr: Some(38.0),
            },
            ..Default::default()
        };
        let codes: Vec<String> = evaluate_cds_rules(&profile)
            .into_iter()
            .map(|a| a.code)
            .collect();
        assert!(codes.contains(&"SPO2_HYPOXEMIA".to_string()));
        assert!(codes.contains(&"HR_TACHYCARDIA".to_string()));
        assert!(codes.contains(&"LAB_POOR_GLYCEMIC_CONTROL".to_string()));
        assert!(codes.contains(&"LAB_CKD_REDUCED_EGFR".to_string()));

        let brady = PatientClinicalProfile {
            patient_id: "p-brady".to_string(),
            vitals: VitalSigns {
                heart_rate: Some(44.0),
                ..Default::default()
            },
            ..Default::default()
        };
        let brady_alerts = evaluate_cds_rules(&brady);
        assert_eq!(brady_alerts.len(), 1);
        assert_eq!(brady_alerts[0].code, "HR_BRADYCARDIA");
    }

    #[test]
    fn test_cds_allergy_direct_and_class_cross_reactivity() {
        let profile = PatientClinicalProfile {
            patient_id: "p-allergy".to_string(),
            vitals: VitalSigns::default(),
            allergies: vec!["Penicillin".to_string(), "NSAID".to_string(), "sulfa".to_string()],
            medications: vec![
                "Amoxicillin 500mg".to_string(),
                "ibuprofen".to_string(),
                "naproxen".to_string(),
                "penicillin V".to_string(),
                "bactrim".to_string(),
            ],
        };

        let alerts = evaluate_cds_rules(&profile);
        let direct_count = alerts
            .iter()
            .filter(|a| a.code == "ALLERGY_DIRECT_CONFLICT")
            .count();
        let class_count = alerts
            .iter()
            .filter(|a| a.code == "ALLERGY_CLASS_CONFLICT")
            .count();

        // penicillin -> penicillin V is direct; amoxicillin, ibuprofen, naproxen, bactrim are class.
        assert_eq!(direct_count, 1);
        assert_eq!(class_count, 4);
        assert!(alerts.iter().all(|a| a.severity == "critical"));
        assert!(alerts.iter().all(|a| a.category == "allergy"));
    }

    #[test]
    fn test_cds_drug_drug_interactions() {
        let profile = PatientClinicalProfile {
            patient_id: "p-ddi".to_string(),
            vitals: VitalSigns::default(),
            allergies: Vec::new(),
            medications: vec![
                "Warfarin 5mg".to_string(),
                "Aspirin 81mg".to_string(),
                "Ibuprofen".to_string(),
                "Lisinopril".to_string(),
                "Spironolactone".to_string(),
                "Simvastatin".to_string(),
                "Clarithromycin".to_string(),
            ],
        };

        let alerts = evaluate_cds_rules(&profile);
        let codes: Vec<&str> = alerts.iter().map(|a| a.code.as_str()).collect();
        assert!(codes.contains(&"DDI_WARFARIN_ASPIRIN"));
        assert!(codes.contains(&"DDI_WARFARIN_NSAID"));
        assert!(codes.contains(&"DDI_ACEI_KSPARING"));
        assert!(codes.contains(&"DDI_SIMVASTATIN_CLARITHROMYCIN"));
        assert_eq!(alerts.len(), 4);
        assert!(alerts.iter().all(|a| a.category == "drug_interaction"));
    }
}
