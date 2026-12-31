use serde::{Deserialize, Serialize};

/// DICOM Part-10 preamble length (128 bytes) plus magic header (`"DICM"`, 4 bytes).
const DICOM_HEADER_LEN: usize = 132;
const DICOM_MAGIC: &[u8; 4] = b"DICM";

/// DICOM Image Metadata
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DicomImage {
    pub patient_id: String,
    pub study_date: String,
    pub modality: String, // CT, MRI, etc.
    pub pixel_data_size: usize,
    pub rows: u16,
    pub columns: u16,
}

fn is_long_vr(vr: &[u8]) -> bool {
    matches!(
        vr,
        b"OB"
            | b"OW"
            | b"OF"
            | b"SQ"
            | b"UT"
            | b"UN"
            | b"UC"
            | b"UR"
            | b"OD"
            | b"OL"
            | b"OV"
            | b"SV"
            | b"UV"
    )
}

fn decode_dicom_string(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .trim_matches(|c: char| c.is_whitespace() || c == '\0')
        .to_string()
}

impl DicomImage {
    /// Parse a binary DICOM Part-10 buffer encoded in Explicit VR Little Endian.
    pub fn parse(data: &[u8]) -> Result<Self, String> {
        if data.len() < DICOM_HEADER_LEN {
            return Err(format!(
                "Invalid DICOM: too small ({} bytes, expected at least {})",
                data.len(),
                DICOM_HEADER_LEN
            ));
        }

        if &data[128..132] != DICOM_MAGIC {
            return Err("Invalid DICOM: missing DICM magic header at offset 128..132".to_string());
        }

        let mut patient_id: Option<String> = None;
        let mut study_date = String::new();
        let mut modality = String::new();
        let mut pixel_data_size = 0usize;
        let mut rows = 0u16;
        let mut columns = 0u16;

        let mut offset = DICOM_HEADER_LEN;
        while data.len() - offset >= 8 {
            let group = u16::from_le_bytes([data[offset], data[offset + 1]]);
            let element = u16::from_le_bytes([data[offset + 2], data[offset + 3]]);
            let vr = &data[offset + 4..offset + 6];

            if !vr[0].is_ascii_uppercase() || !vr[1].is_ascii_uppercase() {
                break;
            }

            let (value_start, value_len) = if is_long_vr(vr) {
                if data.len() - offset < 12 {
                    break;
                }
                let len = u32::from_le_bytes([
                    data[offset + 8],
                    data[offset + 9],
                    data[offset + 10],
                    data[offset + 11],
                ]) as usize;
                (offset + 12, len)
            } else {
                let len = u16::from_le_bytes([data[offset + 6], data[offset + 7]]) as usize;
                (offset + 8, len)
            };

            let Some(value_end) = value_start.checked_add(value_len) else {
                break;
            };
            if value_end > data.len() {
                break;
            }

            let value = &data[value_start..value_end];
            match (group, element) {
                (0x0010, 0x0020) => {
                    patient_id = Some(decode_dicom_string(value));
                }
                (0x0008, 0x0020) => {
                    study_date = decode_dicom_string(value);
                }
                (0x0008, 0x0060) => {
                    modality = decode_dicom_string(value);
                }
                (0x0028, 0x0010) if value.len() >= 2 => {
                    rows = u16::from_le_bytes([value[0], value[1]]);
                }
                (0x0028, 0x0011) if value.len() >= 2 => {
                    columns = u16::from_le_bytes([value[0], value[1]]);
                }
                (0x7FE0, 0x0010) => {
                    pixel_data_size = value.len();
                }
                _ => {}
            }

            offset = value_end;
        }

        Ok(DicomImage {
            patient_id: patient_id.unwrap_or_else(|| "ANONYMOUS".to_string()),
            study_date,
            modality,
            pixel_data_size,
            rows,
            columns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DicomBuilder {
        buf: Vec<u8>,
    }

    impl DicomBuilder {
        fn new() -> Self {
            let mut buf = vec![0u8; 128];
            buf.extend_from_slice(DICOM_MAGIC);
            Self { buf }
        }

        fn push_element(mut self, group: u16, element: u16, vr: &[u8; 2], value: &[u8]) -> Self {
            self.buf.extend_from_slice(&group.to_le_bytes());
            self.buf.extend_from_slice(&element.to_le_bytes());
            self.buf.extend_from_slice(vr);
            if is_long_vr(vr) {
                self.buf.extend_from_slice(&[0u8, 0u8]);
                self.buf
                    .extend_from_slice(&(value.len() as u32).to_le_bytes());
            } else {
                self.buf
                    .extend_from_slice(&(value.len() as u16).to_le_bytes());
            }
            self.buf.extend_from_slice(value);
            self
        }

        fn push_u16(self, group: u16, element: u16, value: u16) -> Self {
            self.push_element(group, element, b"US", &value.to_le_bytes())
        }

        fn build(self) -> Vec<u8> {
            self.buf
        }
    }

    #[test]
    fn rejects_short_buffer() {
        let err = DicomImage::parse(&[0u8; 127]).unwrap_err();
        assert!(err.contains("too small"), "unexpected error: {err}");

        let err = DicomImage::parse(&[0u8; 131]).unwrap_err();
        assert!(err.contains("too small"), "unexpected error: {err}");
    }

    #[test]
    fn rejects_invalid_magic_header() {
        let mut buf = vec![0u8; 132];
        buf[128..132].copy_from_slice(b"NOPE");
        let err = DicomImage::parse(&buf).unwrap_err();
        assert!(err.contains("DICM"), "unexpected error: {err}");
    }

    #[test]
    fn parses_explicit_vr_little_endian_metadata_and_pixel_data() {
        let pixel_bytes = vec![0xABu8; 1024];
        let data = DicomBuilder::new()
            .push_element(0x0002, 0x0010, b"UI", b"1.2.840.10008.1.2.1\0")
            .push_element(0x0008, 0x0020, b"DA", b"20261231")
            .push_element(0x0008, 0x0060, b"CS", b"CT ")
            .push_element(0x0010, 0x0020, b"LO", b"PAT-42  ")
            .push_u16(0x0028, 0x0010, 256)
            .push_u16(0x0028, 0x0011, 320)
            .push_element(0x7FE0, 0x0010, b"OW", &pixel_bytes)
            .build();

        let img = DicomImage::parse(&data).expect("valid synthetic DICOM");
        assert_eq!(img.patient_id, "PAT-42");
        assert_eq!(img.study_date, "20261231");
        assert_eq!(img.modality, "CT");
        assert_eq!(img.rows, 256);
        assert_eq!(img.columns, 320);
        assert_eq!(img.pixel_data_size, pixel_bytes.len());
    }

    #[test]
    fn defaults_patient_id_and_pixel_size_when_tags_absent() {
        let data = DicomBuilder::new()
            .push_element(0x0008, 0x0060, b"CS", b"MR")
            .push_u16(0x0028, 0x0010, 128)
            .build();

        let img = DicomImage::parse(&data).expect("valid minimal DICOM");
        assert_eq!(img.patient_id, "ANONYMOUS");
        assert_eq!(img.study_date, "");
        assert_eq!(img.modality, "MR");
        assert_eq!(img.rows, 128);
        assert_eq!(img.columns, 0);
        assert_eq!(img.pixel_data_size, 0);
    }

    #[test]
    fn stops_safely_on_truncated_element_length() {
        let mut data = DicomBuilder::new()
            .push_element(0x0010, 0x0020, b"LO", b"SAFE-1")
            .push_element(0x0008, 0x0060, b"CS", b"US")
            .build();
        // Append an OB element declaring 100 bytes with only 4 bytes present.
        data.extend_from_slice(&0x7FE0u16.to_le_bytes());
        data.extend_from_slice(&0x0010u16.to_le_bytes());
        data.extend_from_slice(b"OB");
        data.extend_from_slice(&[0u8, 0u8]);
        data.extend_from_slice(&100u32.to_le_bytes());
        data.extend_from_slice(&[1, 2, 3, 4]);

        let img = DicomImage::parse(&data).expect("truncated tail should stop safely");
        assert_eq!(img.patient_id, "SAFE-1");
        assert_eq!(img.modality, "US");
        assert_eq!(img.pixel_data_size, 0);
    }
}
