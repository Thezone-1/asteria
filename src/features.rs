use serde::Serialize;

use crate::alert::Alert;

/// Rates over gaps shorter than this are dominated by noise between same-night visits.
const MIN_RATE_GAP_DAYS: f64 = 1.0 / 24.0;
/// Two bands count as simultaneous for a colour when measured within this window.
const COLOUR_WINDOW_DAYS: f64 = 1.0;

/// Light-curve features computed from the history inside one alert. No cross-alert state.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Features {
    pub ndet: u32,
    pub ndet_band: u32,
    pub days_since_first: Option<f64>,
    pub days_since_prev: Option<f64>,
    pub days_since_nondet: Option<f64>,
    /// Brightening rate against the previous detection in the same band, in mag/day.
    /// Positive means the source got brighter.
    pub rise_rate: Option<f64>,
    pub peak_mag: Option<f64>,
    pub gr_color: Option<f64>,
    pub gal_b: f64,
}

impl Features {
    pub fn compute(a: &Alert) -> Features {
        let current_det = a.positive == Some(true) && a.mag.is_some();
        let past = a.history.iter().filter(|p| p.detection && p.mjd < a.mjd);

        let mut f = Features {
            gal_b: galactic_latitude(a.ra, a.dec),
            ..Default::default()
        };
        let mut first: Option<f64> = None;
        let mut prev: Option<f64> = None;
        let mut prev_same_band: Option<(f64, f64)> = None;
        let mut peak: Option<f64> = None;
        let mut latest = [None::<(f64, f64)>; 2];

        for p in past {
            f.ndet += 1;
            first = Some(first.map_or(p.mjd, |m| m.min(p.mjd)));
            prev = Some(prev.map_or(p.mjd, |m| m.max(p.mjd)));
            let Some(mag) = p.mag else { continue };
            peak = Some(peak.map_or(mag, |m: f64| m.min(mag)));
            if p.band == a.band && a.mjd - p.mjd >= MIN_RATE_GAP_DAYS && prev_same_band.is_none_or(|(m, _)| p.mjd > m) {
                prev_same_band = Some((p.mjd, mag));
            }
            if p.band == a.band {
                f.ndet_band += 1;
            }
            track_colour(&mut latest, &p.band, p.mjd, mag, a.mjd);
        }

        if current_det {
            let mag = a.mag.unwrap();
            f.ndet += 1;
            f.ndet_band += 1;
            peak = Some(peak.map_or(mag, |m| m.min(mag)));
            track_colour(&mut latest, &a.band, a.mjd, mag, a.mjd);
            if let Some((pm, pmag)) = prev_same_band {
                f.rise_rate = Some((pmag - mag) / (a.mjd - pm));
            }
        }

        f.days_since_first = first.map(|m| a.mjd - m).or(current_det.then_some(0.0));
        f.days_since_prev = prev.map(|m| a.mjd - m);
        f.days_since_nondet = a
            .history
            .iter()
            .filter(|p| !p.detection && p.mjd < a.mjd)
            .map(|p| a.mjd - p.mjd)
            .reduce(f64::min);
        f.peak_mag = peak;
        if let [Some((_, g)), Some((_, r))] = latest {
            f.gr_color = Some(g - r);
        }
        f
    }
}

fn track_colour(latest: &mut [Option<(f64, f64)>; 2], band: &str, mjd: f64, mag: f64, now: f64) {
    let slot = match band {
        "g" => 0,
        "r" => 1,
        _ => return,
    };
    if now - mjd <= COLOUR_WINDOW_DAYS && latest[slot].is_none_or(|(m, _)| mjd >= m) {
        latest[slot] = Some((mjd, mag));
    }
}

/// Galactic latitude in degrees for ICRS/J2000 coordinates in degrees.
pub fn galactic_latitude(ra: f64, dec: f64) -> f64 {
    const RA_NGP: f64 = 192.859_48;
    const DEC_NGP: f64 = 27.128_25;
    let (ra, dec) = (ra.to_radians(), dec.to_radians());
    let (ra_p, dec_p) = (RA_NGP.to_radians(), DEC_NGP.to_radians());
    let sin_b = dec.sin() * dec_p.sin() + dec.cos() * dec_p.cos() * (ra - ra_p).cos();
    sin_b.clamp(-1.0, 1.0).asin().to_degrees()
}
