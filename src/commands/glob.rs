fn class_match(class: &[u8], ch: u8) -> bool {
    let (negate, class) = match class.first() {
        Some(b'^') | Some(b'!') => (true, &class[1..]),
        _ => (false, class),
    };
    let mut i = 0;
    let mut found = false;
    while i < class.len() {
        if i + 2 < class.len() && class[i + 1] == b'-' {
            if ch >= class[i] && ch <= class[i + 2] {
                found = true;
            }
            i += 3;
        } else {
            if ch == class[i] {
                found = true;
            }
            i += 1;
        }
    }
    if negate { !found } else { found }
}

/// Iterative glob match — O(N·M) worst case, no stack growth.
///
/// Supports Redis-compatible glob syntax: `*` (any sequence), `?` (any single
/// byte), `[abc]` / `[a-z]` / `[^abc]` character classes.
pub(crate) fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let mut pi = 0usize; // current position in pattern
    let mut ti = 0usize; // current position in text
    // Saved positions used for backtracking when a `*` was seen.
    // `usize::MAX` means "no star seen yet".
    let mut star_pi = usize::MAX;
    let mut star_ti = 0usize;

    loop {
        if ti < text.len() {
            if pi < pattern.len() {
                match pattern[pi] {
                    b'*' => {
                        // Record where the star is; advance pattern but not text
                        // so we first try matching zero characters.
                        star_pi = pi;
                        star_ti = ti;
                        pi += 1;
                    }
                    b'?' => {
                        pi += 1;
                        ti += 1;
                    }
                    b'[' => {
                        match pattern[pi + 1..].iter().position(|&b| b == b']') {
                            Some(rel_end) => {
                                let class = &pattern[pi + 1..pi + 1 + rel_end];
                                let close = pi + 1 + rel_end; // index of ']'
                                if class_match(class, text[ti]) {
                                    pi = close + 1;
                                    ti += 1;
                                } else if star_pi != usize::MAX {
                                    pi = star_pi + 1;
                                    star_ti += 1;
                                    ti = star_ti;
                                } else {
                                    return false;
                                }
                            }
                            None => {
                                // Unclosed '[': treat as literal '['.
                                if text[ti] == b'[' {
                                    pi += 1;
                                    ti += 1;
                                } else if star_pi != usize::MAX {
                                    pi = star_pi + 1;
                                    star_ti += 1;
                                    ti = star_ti;
                                } else {
                                    return false;
                                }
                            }
                        }
                    }
                    p_ch => {
                        if p_ch == text[ti] {
                            pi += 1;
                            ti += 1;
                        } else if star_pi != usize::MAX {
                            pi = star_pi + 1;
                            star_ti += 1;
                            ti = star_ti;
                        } else {
                            return false;
                        }
                    }
                }
            } else if star_pi != usize::MAX {
                // Pattern exhausted but text has more: let the last `*` consume one more char.
                pi = star_pi + 1;
                star_ti += 1;
                ti = star_ti;
            } else {
                return false;
            }
        } else {
            // Text exhausted: skip any trailing `*`s in pattern.
            while pi < pattern.len() && pattern[pi] == b'*' {
                pi += 1;
            }
            return pi == pattern.len();
        }
    }
}
