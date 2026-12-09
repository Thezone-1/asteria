//! Filter expressions: `positive && reliability >= 0.8 && !(xmatch.stars)`.
//!
//! Comparisons with a missing value are false, so `mag < 19` and `mag >= 19` are both false when
//! the alert has no magnitude. Field names are checked when the filter is compiled.

use anyhow::{Result, bail};

use crate::alert::{Alert, as_f64, as_str, unwrap_union};
use crate::features::Features;
use crate::xmatch::Match;
use apache_avro::types::Value as Avro;

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Lit(Lit),
    Field(Field),
    Not(Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Cmp(Op, Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Lit {
    Null,
    Bool(bool),
    Num(f64),
    Str(String),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Field {
    Survey,
    AlertId,
    ObjectId,
    Ra,
    Dec,
    Mjd,
    Band,
    Mag,
    MagErr,
    Flux,
    FluxErr,
    Positive,
    Reliability,
    Ndet,
    NdetBand,
    DaysSinceFirst,
    DaysSincePrev,
    DaysSinceNondet,
    RiseRate,
    PeakMag,
    GrColor,
    GalB,
    /// True when catalog `i` has an entry within its radius.
    Xmatch(usize),
    /// Separation in arcsec to the nearest match in catalog `i`.
    XmatchSep(usize),
    Raw(String),
}

pub struct Ctx<'a> {
    pub alert: &'a Alert,
    pub features: &'a Features,
    /// One slot per configured catalog, in configuration order.
    pub xmatch: &'a [Option<Match>],
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum V<'a> {
    Null,
    Bool(bool),
    Num(f64),
    Str(&'a str),
}

impl Expr {
    pub fn parse(src: &str, catalogs: &[String]) -> Result<Expr> {
        let tokens = lex(src)?;
        let mut p = Parser {
            tokens,
            pos: 0,
            catalogs,
        };
        let e = p.or()?;
        if p.pos != p.tokens.len() {
            bail!("unexpected `{}` at token {}", p.tokens[p.pos], p.pos + 1);
        }
        Ok(e)
    }

    pub fn matches(&self, ctx: &Ctx) -> bool {
        matches!(self.eval(ctx), V::Bool(true))
    }

    fn eval<'a>(&'a self, ctx: &Ctx<'a>) -> V<'a> {
        match self {
            Expr::Lit(Lit::Null) => V::Null,
            Expr::Lit(Lit::Bool(b)) => V::Bool(*b),
            Expr::Lit(Lit::Num(n)) => V::Num(*n),
            Expr::Lit(Lit::Str(s)) => V::Str(s),
            Expr::Field(f) => field(f, ctx),
            Expr::Not(e) => match e.eval(ctx) {
                V::Bool(b) => V::Bool(!b),
                _ => V::Null,
            },
            Expr::And(a, b) => V::Bool(a.matches(ctx) && b.matches(ctx)),
            Expr::Or(a, b) => V::Bool(a.matches(ctx) || b.matches(ctx)),
            Expr::Cmp(op, a, b) => V::Bool(compare(*op, a.eval(ctx), b.eval(ctx))),
        }
    }
}

fn compare(op: Op, a: V, b: V) -> bool {
    use std::cmp::Ordering;
    let ord: Option<Ordering> = match (a, b) {
        (V::Num(x), V::Num(y)) => x.partial_cmp(&y),
        (V::Str(x), V::Str(y)) => Some(x.cmp(y)),
        (V::Bool(x), V::Bool(y)) if matches!(op, Op::Eq | Op::Ne) => Some(x.cmp(&y)),
        _ => None,
    };
    let Some(o) = ord else { return false };
    match op {
        Op::Eq => o.is_eq(),
        Op::Ne => o.is_ne(),
        Op::Lt => o.is_lt(),
        Op::Le => o.is_le(),
        Op::Gt => o.is_gt(),
        Op::Ge => o.is_ge(),
    }
}

fn opt(v: Option<f64>) -> V<'static> {
    v.map_or(V::Null, V::Num)
}

fn field<'a>(f: &Field, ctx: &Ctx<'a>) -> V<'a> {
    let (a, ft) = (ctx.alert, ctx.features);
    match f {
        Field::Survey => V::Str(a.survey.as_str()),
        Field::AlertId => V::Num(a.alert_id as f64),
        Field::ObjectId => V::Str(&a.object_id),
        Field::Ra => V::Num(a.ra),
        Field::Dec => V::Num(a.dec),
        Field::Mjd => V::Num(a.mjd),
        Field::Band => V::Str(&a.band),
        Field::Mag => opt(a.mag),
        Field::MagErr => opt(a.mag_err),
        Field::Flux => opt(a.flux),
        Field::FluxErr => opt(a.flux_err),
        Field::Positive => a.positive.map_or(V::Null, V::Bool),
        Field::Reliability => opt(a.reliability),
        Field::Ndet => V::Num(ft.ndet as f64),
        Field::NdetBand => V::Num(ft.ndet_band as f64),
        Field::DaysSinceFirst => opt(ft.days_since_first),
        Field::DaysSincePrev => opt(ft.days_since_prev),
        Field::DaysSinceNondet => opt(ft.days_since_nondet),
        Field::RiseRate => opt(ft.rise_rate),
        Field::PeakMag => opt(ft.peak_mag),
        Field::GrColor => opt(ft.gr_color),
        Field::GalB => V::Num(ft.gal_b),
        Field::Xmatch(i) => V::Bool(ctx.xmatch.get(*i).is_some_and(Option::is_some)),
        Field::XmatchSep(i) => opt(ctx.xmatch.get(*i).and_then(|m| m.as_ref()).map(|m| m.sep_arcsec)),
        Field::Raw(name) => match a.raw_field(name).map(unwrap_union) {
            None => V::Null,
            Some(Avro::Boolean(b)) => V::Bool(*b),
            Some(v) => as_f64(v)
                .map(V::Num)
                .or_else(|| as_str(v).map(V::Str))
                .unwrap_or(V::Null),
        },
    }
}

fn resolve(name: &str, catalogs: &[String]) -> Result<Field> {
    if let Some(raw) = name.strip_prefix("raw.") {
        return Ok(Field::Raw(raw.to_string()));
    }
    if let Some(rest) = name.strip_prefix("xmatch.") {
        let (cat, sep) = match rest.strip_suffix(".sep") {
            Some(c) => (c, true),
            None => (rest, false),
        };
        let Some(i) = catalogs.iter().position(|c| c == cat) else {
            bail!("unknown catalog `{cat}` in `{name}`; configured: {catalogs:?}");
        };
        return Ok(if sep { Field::XmatchSep(i) } else { Field::Xmatch(i) });
    }
    Ok(match name {
        "survey" => Field::Survey,
        "alert_id" => Field::AlertId,
        "object_id" => Field::ObjectId,
        "ra" => Field::Ra,
        "dec" => Field::Dec,
        "mjd" => Field::Mjd,
        "band" => Field::Band,
        "mag" => Field::Mag,
        "mag_err" => Field::MagErr,
        "flux" => Field::Flux,
        "flux_err" => Field::FluxErr,
        "positive" => Field::Positive,
        "reliability" => Field::Reliability,
        "ndet" => Field::Ndet,
        "ndet_band" => Field::NdetBand,
        "days_since_first" => Field::DaysSinceFirst,
        "days_since_prev" => Field::DaysSincePrev,
        "days_since_nondet" => Field::DaysSinceNondet,
        "rise_rate" => Field::RiseRate,
        "peak_mag" => Field::PeakMag,
        "gr_color" => Field::GrColor,
        "gal_b" => Field::GalB,
        other => bail!("unknown field `{other}` (use `raw.{other}` for a survey field)"),
    })
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Num(f64),
    Str(String),
    Op(&'static str),
    LParen,
    RParen,
}

impl std::fmt::Display for Tok {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Tok::Ident(s) => write!(f, "{s}"),
            Tok::Num(n) => write!(f, "{n}"),
            Tok::Str(s) => write!(f, "'{s}'"),
            Tok::Op(o) => write!(f, "{o}"),
            Tok::LParen => write!(f, "("),
            Tok::RParen => write!(f, ")"),
        }
    }
}

fn lex(src: &str) -> Result<Vec<Tok>> {
    let chars: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
        if let Some(op) = ["&&", "||", "==", "!=", "<=", ">="].into_iter().find(|o| *o == two) {
            out.push(Tok::Op(op));
            i += 2;
            continue;
        }
        match c {
            '(' => out.push(Tok::LParen),
            ')' => out.push(Tok::RParen),
            '<' => out.push(Tok::Op("<")),
            '>' => out.push(Tok::Op(">")),
            '!' => out.push(Tok::Op("!")),
            '-' => out.push(Tok::Op("-")),
            '\'' | '"' => {
                let end = chars[i + 1..]
                    .iter()
                    .position(|&q| q == c)
                    .ok_or_else(|| anyhow::anyhow!("unterminated string at {i}"))?;
                out.push(Tok::Str(chars[i + 1..i + 1 + end].iter().collect()));
                i += end + 2;
                continue;
            }
            c if c.is_ascii_digit() || c == '.' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric()
                        || chars[i] == '.'
                        || ((chars[i] == '-' || chars[i] == '+') && matches!(chars[i - 1], 'e' | 'E')))
                {
                    i += 1;
                }
                let s: String = chars[start..i].iter().collect();
                out.push(Tok::Num(s.parse().map_err(|_| anyhow::anyhow!("bad number `{s}`"))?));
                continue;
            }
            c if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.') {
                    i += 1;
                }
                let s: String = chars[start..i].iter().collect();
                out.push(match s.as_str() {
                    "and" => Tok::Op("&&"),
                    "or" => Tok::Op("||"),
                    "not" => Tok::Op("!"),
                    _ => Tok::Ident(s),
                });
                continue;
            }
            other => bail!("unexpected character `{other}` at {i}"),
        }
        i += 1;
    }
    Ok(out)
}

struct Parser<'c> {
    tokens: Vec<Tok>,
    pos: usize,
    catalogs: &'c [String],
}

impl Parser<'_> {
    fn peek_op(&self, op: &str) -> bool {
        matches!(self.tokens.get(self.pos), Some(Tok::Op(o)) if *o == op)
    }

    fn or(&mut self) -> Result<Expr> {
        let mut e = self.and()?;
        while self.peek_op("||") {
            self.pos += 1;
            e = Expr::Or(Box::new(e), Box::new(self.and()?));
        }
        Ok(e)
    }

    fn and(&mut self) -> Result<Expr> {
        let mut e = self.not()?;
        while self.peek_op("&&") {
            self.pos += 1;
            e = Expr::And(Box::new(e), Box::new(self.not()?));
        }
        Ok(e)
    }

    fn not(&mut self) -> Result<Expr> {
        if self.peek_op("!") {
            self.pos += 1;
            return Ok(Expr::Not(Box::new(self.not()?)));
        }
        self.cmp()
    }

    fn cmp(&mut self) -> Result<Expr> {
        let left = self.primary()?;
        let op = match self.tokens.get(self.pos) {
            Some(Tok::Op("==")) => Op::Eq,
            Some(Tok::Op("!=")) => Op::Ne,
            Some(Tok::Op("<")) => Op::Lt,
            Some(Tok::Op("<=")) => Op::Le,
            Some(Tok::Op(">")) => Op::Gt,
            Some(Tok::Op(">=")) => Op::Ge,
            _ => return Ok(left),
        };
        self.pos += 1;
        let right = self.primary()?;
        Ok(Expr::Cmp(op, Box::new(left), Box::new(right)))
    }

    fn primary(&mut self) -> Result<Expr> {
        let Some(tok) = self.tokens.get(self.pos).cloned() else {
            bail!("expression ends too early");
        };
        self.pos += 1;
        Ok(match tok {
            Tok::Num(n) => Expr::Lit(Lit::Num(n)),
            Tok::Str(s) => Expr::Lit(Lit::Str(s)),
            Tok::Op("-") => match self.tokens.get(self.pos) {
                Some(Tok::Num(n)) => {
                    self.pos += 1;
                    Expr::Lit(Lit::Num(-n))
                }
                _ => bail!("`-` must be followed by a number"),
            },
            Tok::Ident(s) => match s.as_str() {
                "true" => Expr::Lit(Lit::Bool(true)),
                "false" => Expr::Lit(Lit::Bool(false)),
                "null" => Expr::Lit(Lit::Null),
                _ => Expr::Field(resolve(&s, self.catalogs)?),
            },
            Tok::LParen => {
                let e = self.or()?;
                if self.tokens.get(self.pos) != Some(&Tok::RParen) {
                    bail!("missing `)`");
                }
                self.pos += 1;
                e
            }
            other => bail!("unexpected `{other}`"),
        })
    }
}
