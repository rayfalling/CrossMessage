//! Filename and hash helpers for the file-transfer endpoints.

/// Make a user-supplied filename safe to store and to echo back in headers.
/// Path separators, control characters, and characters that are invalid on
/// Windows are replaced with `_`; directory components are therefore dropped.
pub fn sanitize_filename(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let unsafe_char =
            ch.is_control() || matches!(ch, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|');
        out.push(if unsafe_char { '_' } else { ch });
    }

    let mut cleaned: String = out.trim().chars().take(200).collect();
    // Trailing dots are problematic on Windows and are never meaningful.
    while cleaned.ends_with('.') {
        cleaned.pop();
    }
    if cleaned.is_empty() {
        return "upload.bin".to_string();
    }

    // Windows reserved device names cannot be created as files.
    let upper = cleaned.to_ascii_uppercase();
    let reserved = [
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
        "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    if reserved.contains(&upper.as_str()) {
        return format!("_{cleaned}");
    }
    cleaned.to_string()
}

/// A sha256 file id is exactly 64 lowercase hex characters.
pub fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_path_separators_and_controls() {
        assert_eq!(sanitize_filename("../../etc/passwd"), ".._.._etc_passwd");
        assert_eq!(sanitize_filename("a\u{0}b.txt"), "a_b.txt");
        assert_eq!(sanitize_filename("  "), "upload.bin");
        assert_eq!(sanitize_filename("..."), "upload.bin");
        assert_eq!(sanitize_filename("CON"), "_CON");
        assert_eq!(sanitize_filename("report.csv"), "report.csv");
    }

    #[test]
    fn sha256_shape() {
        assert!(is_sha256_hex(&"a".repeat(64)));
        assert!(!is_sha256_hex(&"A".repeat(64)));
        assert!(!is_sha256_hex("abc"));
    }
}
