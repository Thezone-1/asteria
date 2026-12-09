use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Serialize;

#[derive(Debug, Clone)]
struct Entry {
    id: String,
    ra: f64,
    dec: f64,
    radius_deg: f64,
}

/// A static catalog held in memory and bucketed by HEALPix nested cells.
pub struct Catalog {
    pub name: String,
    depth: u8,
    max_radius_deg: f64,
    cells: HashMap<u64, Vec<u32>>,
    entries: Vec<Entry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Match {
    pub catalog: String,
    pub id: String,
    pub sep_arcsec: f64,
    /// Number of catalog entries within their match radius; `id` is the nearest.
    pub count: u32,
}

impl Catalog {
    /// Reads a CSV with a header row containing `id`, `ra`, `dec` and optionally `radius_arcsec`.
    /// Plain comma separation, no quoted fields.
    pub fn load(name: &str, path: &Path, default_radius_arcsec: f64) -> Result<Catalog> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading catalog {}", path.display()))?;
        let mut lines = text.lines().filter(|l| !l.trim().is_empty() && !l.starts_with('#'));
        let header: Vec<&str> = lines
            .next()
            .context("empty catalog")?
            .split(',')
            .map(str::trim)
            .collect();
        let col = |n: &str| header.iter().position(|h| h.eq_ignore_ascii_case(n));
        let (Some(ci), Some(cra), Some(cdec)) = (col("id"), col("ra"), col("dec")) else {
            bail!("catalog {} needs id, ra, dec columns", path.display());
        };
        let crad = col("radius_arcsec");
        let mut entries = Vec::new();
        for (n, line) in lines.enumerate() {
            let cols: Vec<&str> = line.split(',').map(str::trim).collect();
            let get = |i: usize| cols.get(i).copied().unwrap_or("");
            let parse = |i: usize| -> Result<f64> {
                get(i)
                    .parse::<f64>()
                    .with_context(|| format!("{}: row {}", path.display(), n + 2))
            };
            let radius = match crad.map(get) {
                Some(s) if !s.is_empty() => s.parse::<f64>()?,
                _ => default_radius_arcsec,
            };
            entries.push(Entry {
                id: get(ci).to_string(),
                ra: parse(cra)?,
                dec: parse(cdec)?,
                radius_deg: radius / 3600.0,
            });
        }
        Ok(Catalog::build(name, entries))
    }

    pub fn from_rows(name: &str, rows: &[(&str, f64, f64, f64)]) -> Catalog {
        let entries = rows
            .iter()
            .map(|&(id, ra, dec, r)| Entry {
                id: id.into(),
                ra,
                dec,
                radius_deg: r / 3600.0,
            })
            .collect();
        Catalog::build(name, entries)
    }

    fn build(name: &str, entries: Vec<Entry>) -> Catalog {
        let max_radius_deg = entries.iter().map(|e| e.radius_deg).fold(0.0, f64::max);
        let depth = depth_for(max_radius_deg);
        let mut cells: HashMap<u64, Vec<u32>> = HashMap::new();
        for (i, e) in entries.iter().enumerate() {
            let h = cdshealpix::nested::hash(depth, e.ra.to_radians(), e.dec.to_radians());
            cells.entry(h).or_default().push(i as u32);
        }
        Catalog {
            name: name.to_string(),
            depth,
            max_radius_deg,
            cells,
            entries,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn query(&self, ra: f64, dec: f64) -> Option<Match> {
        if self.entries.is_empty() {
            return None;
        }
        let bmoc = cdshealpix::nested::cone_coverage_approx(
            self.depth,
            ra.to_radians(),
            dec.to_radians(),
            self.max_radius_deg.to_radians(),
        );
        let mut best: Option<(f64, u32)> = None;
        let mut count = 0;
        for cell in bmoc.flat_iter() {
            for &i in self.cells.get(&cell).map(Vec::as_slice).unwrap_or(&[]) {
                let e = &self.entries[i as usize];
                let sep = angular_sep_deg(ra, dec, e.ra, e.dec);
                if sep <= e.radius_deg {
                    count += 1;
                    if best.is_none_or(|(s, _)| sep < s) {
                        best = Some((sep, i));
                    }
                }
            }
        }
        best.map(|(sep, i)| Match {
            catalog: self.name.clone(),
            id: self.entries[i as usize].id.clone(),
            sep_arcsec: sep * 3600.0,
            count,
        })
    }
}

/// Deepest HEALPix depth whose cells are still at least as wide as the match radius,
/// so a cone touches only a handful of cells.
fn depth_for(radius_deg: f64) -> u8 {
    let mut depth = 0u8;
    while depth < 24 {
        let next = cdshealpix::nested::get(depth + 1);
        let cell_deg = (4.0 * std::f64::consts::PI / next.n_hash() as f64).sqrt().to_degrees();
        if cell_deg < radius_deg.max(1e-6) {
            break;
        }
        depth += 1;
    }
    depth
}

pub fn angular_sep_deg(ra1: f64, dec1: f64, ra2: f64, dec2: f64) -> f64 {
    let (ra1, dec1, ra2, dec2) = (ra1.to_radians(), dec1.to_radians(), ra2.to_radians(), dec2.to_radians());
    let a = ((dec2 - dec1) / 2.0).sin().powi(2) + dec1.cos() * dec2.cos() * ((ra2 - ra1) / 2.0).sin().powi(2);
    (2.0 * a.sqrt().min(1.0).asin()).to_degrees()
}
