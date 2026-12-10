//! Go's `flag` package, as the command uses it: a `FlagSet` with
//! `ContinueOnError`, string, int, bool and duration flags, Go's parsing
//! rules (`-x=v`, `-x v`, `--x=v`, bool `-x`, `--` ends the flags, the
//! first non-flag ends them too), its error lines, and its usage text.

use std::fmt;
use std::io::Write as _;

use super::gofmt::{self, NumError, quote};

/// Where a flag's parsed value goes.
enum Value<'a> {
    Str(&'a mut String),
    Int(&'a mut i64),
    Bool(&'a mut bool),
    /// Nanoseconds, as Go's `time.Duration`.
    Duration(&'a mut i64),
}

impl Value<'_> {
    /// Go's `Value.Set`.
    fn set(&mut self, s: &str) -> Result<(), NumError> {
        match self {
            Value::Str(p) => **p = s.to_string(),
            Value::Int(p) => **p = gofmt::parse_int(s)?,
            Value::Bool(p) => **p = gofmt::parse_bool(s)?,
            Value::Duration(p) => **p = gofmt::parse_duration(s).map_err(|_| NumError::Syntax)?,
        }
        Ok(())
    }

    /// The `String()` of the type's zero value, which usage leaves out.
    fn zero(&self) -> &'static str {
        match self {
            Value::Str(_) => "",
            Value::Int(_) => "0",
            Value::Bool(_) => "false",
            Value::Duration(_) => "0s",
        }
    }

    /// The type name usage shows (UnquoteUsage); none for a bool.
    fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::Int(_) => "int",
            Value::Bool(_) => "",
            Value::Duration(_) => "duration",
        }
    }
}

struct Flag<'a> {
    name: &'static str,
    usage: &'static str,
    value: Value<'a>,
    def_value: String,
}

/// Why parsing stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// `-h` or `-help` (Go's `flag.ErrHelp`).
    Help,
    /// A bad flag; the text is Go's, already printed with the usage.
    Bad(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Help => f.write_str("flag: help requested"),
            Error::Bad(msg) => f.write_str(msg),
        }
    }
}

/// Go's `flag.FlagSet` with `ContinueOnError`. Errors and usage go to
/// stderr, as Go's default output.
pub struct FlagSet<'a> {
    name: &'static str,
    flags: Vec<Flag<'a>>,
}

impl<'a> FlagSet<'a> {
    /// Go's `flag.NewFlagSet(name, flag.ContinueOnError)`.
    pub fn new(name: &'static str) -> FlagSet<'a> {
        FlagSet {
            name,
            flags: Vec::new(),
        }
    }

    fn define(
        &mut self,
        name: &'static str,
        value: Value<'a>,
        def_value: String,
        usage: &'static str,
    ) {
        assert!(
            !self.flags.iter().any(|f| f.name == name),
            "flag redefined: {name}"
        );
        self.flags.push(Flag {
            name,
            usage,
            value,
            def_value,
        });
    }

    /// Go's `StringVar`.
    pub fn string_var(
        &mut self,
        p: &'a mut String,
        name: &'static str,
        value: &str,
        usage: &'static str,
    ) {
        *p = value.to_string();
        self.define(name, Value::Str(p), value.to_string(), usage);
    }

    /// Go's `IntVar`.
    pub fn int_var(&mut self, p: &'a mut i64, name: &'static str, value: i64, usage: &'static str) {
        *p = value;
        self.define(name, Value::Int(p), value.to_string(), usage);
    }

    /// Go's `BoolVar`.
    pub fn bool_var(
        &mut self,
        p: &'a mut bool,
        name: &'static str,
        value: bool,
        usage: &'static str,
    ) {
        *p = value;
        self.define(name, Value::Bool(p), value.to_string(), usage);
    }

    /// Go's `DurationVar`, in nanoseconds.
    pub fn duration_var(
        &mut self,
        p: &'a mut i64,
        name: &'static str,
        value: i64,
        usage: &'static str,
    ) {
        *p = value;
        self.define(
            name,
            Value::Duration(p),
            gofmt::format_duration(value),
            usage,
        );
    }

    /// Go's `Parse`: sets the flags `args` name and returns the arguments
    /// after them. A bad flag prints its error and the usage to stderr;
    /// `-h`/`-help` prints the usage.
    pub fn parse(&mut self, args: &[String]) -> Result<Vec<String>, Error> {
        let mut args = args;
        loop {
            let Some(s) = args.first() else {
                return Ok(Vec::new());
            };
            let b = s.as_bytes();
            if b.len() < 2 || b[0] != b'-' {
                return Ok(args.to_vec());
            }
            let mut minuses = 1;
            if b[1] == b'-' {
                minuses += 1;
                if b.len() == 2 {
                    return Ok(args[1..].to_vec());
                }
            }
            let mut name = &s[minuses..];
            if name.is_empty() || name.starts_with('-') || name.starts_with('=') {
                return Err(self.failf(format!("bad flag syntax: {s}")));
            }
            args = &args[1..];
            let mut value = None;
            // The '=' cannot be first.
            if let Some(i) = name.bytes().skip(1).position(|c| c == b'=') {
                value = Some(&name[i + 2..]);
                name = &name[..i + 1];
            }
            let Some(idx) = self.flags.iter().position(|f| f.name == name) else {
                if name == "help" || name == "h" {
                    self.print_usage();
                    return Err(Error::Help);
                }
                return Err(self.failf(format!("flag provided but not defined: -{name}")));
            };
            if let Value::Bool(_) = self.flags[idx].value {
                if let Some(v) = value {
                    if let Err(e) = self.flags[idx].value.set(v) {
                        let msg = format!(
                            "invalid boolean value {} for -{name}: {}",
                            quote(v),
                            e.text()
                        );
                        return Err(self.failf(msg));
                    }
                } else {
                    // "true" always parses.
                    let _ = self.flags[idx].value.set("true");
                }
                continue;
            }
            let value = match value {
                Some(v) => v.to_string(),
                None => match args.first() {
                    Some(next) => {
                        args = &args[1..];
                        next.clone()
                    }
                    None => return Err(self.failf(format!("flag needs an argument: -{name}"))),
                },
            };
            if let Err(e) = self.flags[idx].value.set(&value) {
                let msg = format!(
                    "invalid value {} for flag -{name}: {}",
                    quote(&value),
                    e.text()
                );
                return Err(self.failf(msg));
            }
        }
    }

    /// Go's `failf`: prints msg and the usage, and returns msg as the error.
    fn failf(&self, msg: String) -> Error {
        let mut out = std::io::stderr().lock();
        let _ = write!(out, "{msg}\n{}", self.usage());
        Error::Bad(msg)
    }

    fn print_usage(&self) {
        let _ = std::io::stderr().lock().write_all(self.usage().as_bytes());
    }

    /// Go's default usage text: `Usage of NAME:` and `PrintDefaults`.
    pub fn usage(&self) -> String {
        let mut out = format!("Usage of {}:\n", self.name);
        let mut flags: Vec<&Flag<'_>> = self.flags.iter().collect();
        flags.sort_by_key(|f| f.name);
        for f in flags {
            let mut b = format!("  -{}", f.name);
            let (name, usage) = unquote_usage(f);
            if !name.is_empty() {
                b.push(' ');
                b.push_str(&name);
            }
            if b.len() <= 4 {
                b.push('\t');
            } else {
                b.push_str("\n    \t");
            }
            b.push_str(&usage.replace('\n', "\n    \t"));
            if f.def_value != f.value.zero() {
                if let Value::Str(_) = f.value {
                    b.push_str(&format!(" (default {})", quote(&f.def_value)));
                } else {
                    b.push_str(&format!(" (default {})", f.def_value));
                }
            }
            out.push_str(&b);
            out.push('\n');
        }
        out
    }
}

/// Go's `UnquoteUsage`: a back-quoted word in the usage names the value;
/// otherwise the type does.
fn unquote_usage(f: &Flag<'_>) -> (String, String) {
    let usage = f.usage;
    if let Some(i) = usage.find('`')
        && let Some(j) = usage[i + 1..].find('`')
    {
        let name = &usage[i + 1..i + 1 + j];
        let rest = format!("{}{}{}", &usage[..i], name, &usage[i + 2 + j..]);
        return (name.to_string(), rest);
    }
    (f.value.type_name().to_string(), usage.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    struct Vals {
        s: String,
        n: i64,
        b: bool,
        d: i64,
    }

    fn parse(a: &[&str]) -> (Result<Vec<String>, Error>, Vals) {
        let mut v = Vals {
            s: String::new(),
            n: 0,
            b: false,
            d: 0,
        };
        let r = {
            let mut fs = FlagSet::new("t");
            fs.string_var(&mut v.s, "str", "def", "a string");
            fs.int_var(&mut v.n, "num", 7, "a number");
            fs.bool_var(&mut v.b, "b", false, "a bool");
            fs.duration_var(&mut v.d, "dur", 30_000_000_000, "a duration");
            fs.parse(&args(a))
        };
        (r, v)
    }

    #[test]
    fn syntax_like_go() {
        let (r, v) = parse(&[
            "-str=x", "--num", "0x10", "-b", "-dur", "1m", "rest", "-b=false",
        ]);
        assert_eq!(r, Ok(args(&["rest", "-b=false"])));
        assert_eq!(
            (v.s.as_str(), v.n, v.b, v.d),
            ("x", 16, true, 60_000_000_000)
        );

        let (r, v) = parse(&["-b=false", "--str", "-num", "--", "-b"]);
        assert_eq!(r, Ok(args(&["-b"])));
        assert_eq!((v.s.as_str(), v.b, v.n), ("-num", false, 7));

        let (r, _) = parse(&["-", "-b"]);
        assert_eq!(r, Ok(args(&["-", "-b"])));
        let (r, v) = parse(&["-str="]);
        assert_eq!((r, v.s.as_str()), (Ok(vec![]), ""));
    }

    #[test]
    fn errors_like_go() {
        for (a, want) in [
            (vec!["-nope"], "flag provided but not defined: -nope"),
            (vec!["---b"], "bad flag syntax: ---b"),
            (vec!["-=x"], "bad flag syntax: -=x"),
            (vec!["--=x"], "bad flag syntax: --=x"),
            (vec!["-num"], "flag needs an argument: -num"),
            (
                vec!["-num=x"],
                r#"invalid value "x" for flag -num: parse error"#,
            ),
            (
                vec!["-num", "1e99999999999999999999"],
                r#"invalid value "1e99999999999999999999" for flag -num: parse error"#,
            ),
            (
                vec!["-num", "99999999999999999999"],
                r#"invalid value "99999999999999999999" for flag -num: value out of range"#,
            ),
            (
                vec!["-dur=5"],
                r#"invalid value "5" for flag -dur: parse error"#,
            ),
            (
                vec!["-b=maybe"],
                r#"invalid boolean value "maybe" for -b: parse error"#,
            ),
        ] {
            assert_eq!(parse(&a).0, Err(Error::Bad(want.to_string())), "{a:?}");
        }
        for a in [["-h"], ["-help"], ["--help"], ["-h=x"]] {
            let r = parse(&a).0;
            assert_eq!(r, Err(Error::Help));
            assert_eq!(r.unwrap_err().to_string(), "flag: help requested");
        }
    }

    #[test]
    fn usage_like_go() {
        let (mut s, mut n, mut b, mut d, mut q) = (String::new(), 0, false, 0, String::new());
        let mut fs = FlagSet::new("t");
        fs.string_var(&mut s, "str", "def", "a string\nsecond line");
        fs.int_var(&mut n, "num", 0, "a number");
        fs.bool_var(&mut b, "b", true, "a bool");
        fs.duration_var(&mut d, "dur", 1_500_000_000, "a duration");
        fs.string_var(&mut q, "q", "", "a `path` to read");
        assert_eq!(
            fs.usage(),
            "Usage of t:\n  -b\ta bool (default true)\n  -dur duration\n    \ta duration (default 1.5s)\n  \
             -num int\n    \ta number\n  -q path\n    \ta path to read\n  \
             -str string\n    \ta string\n    \tsecond line (default \"def\")\n"
        );
    }
}
