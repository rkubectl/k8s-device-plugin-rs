//! Exact quantities for device capacities and shared counters.
//!
//! Syntax, nano rounding and BinarySI saturation follow Kubernetes v1.36
//! apimachinery/pkg/api/resource/{quantity,suffix}.go. BigDecimal owns the
//! decimal representation; this module adds Kubernetes units and wire forms.

use std::cmp::Ordering;
use std::fmt;
use std::ops::Add;
use std::ops::Mul;
use std::ops::Sub;
use std::str::FromStr;

use bigdecimal::BigDecimal;
use bigdecimal::RoundingMode;
use bigdecimal::Signed as _;
use bigdecimal::ToPrimitive as _;
use bigdecimal::Zero as _;

#[cfg(feature = "k8s-openapi")]
mod openapi;

const DECIMAL_SUFFIXES: [(i64, &str); 10] = [
    (-9, "n"),
    (-6, "u"),
    (-3, "m"),
    (0, ""),
    (3, "k"),
    (6, "M"),
    (9, "G"),
    (12, "T"),
    (15, "P"),
    (18, "E"),
];
const BINARY_SUFFIXES: [&str; 6] = ["Ki", "Mi", "Gi", "Ti", "Pi", "Ei"];
const MAX_WIRE_EXPONENT_GROUP: i64 = i32::MAX as i64 / 3 * 3;
// Aligning compact decimals can expand their coefficient by the scale gap.
const MAX_ARITHMETIC_SCALE_GAP: u64 = 10_000;

#[derive(Clone, Copy, Debug)]
enum Format {
    DecimalSI,
    BinarySI,
    DecimalExponent,
}

/// An exact Kubernetes resource quantity, for example `"0.5"` or `"1.5Gi"`.
///
/// Parse strings with [`FromStr`] or construct integers with [`From`]. Values
/// are rounded away from zero to nano precision, as in Kubernetes. Equality
/// and ordering compare numeric values independently of units or spelling.
/// Addition, subtraction, and multiplication by any [`Into<i64>`] scalar are exact.
/// Use [`Self::checked_add`] and [`Self::checked_sub`] for inputs whose
/// exponents may differ by more than 10,000 decimal places.
///
/// ```
/// use k8s_quantity::Quantity;
/// let half: Quantity = "0.5".parse()?;
/// assert_eq!(half, "500m".parse()?);
/// assert_eq!(half.to_string(), "500m");
/// assert_eq!(Quantity::from(2).to_string(), "2");
/// # Ok::<(), k8s_quantity::QuantityParseError>(())
/// ```
#[derive(Clone, Debug)]
pub struct Quantity {
    value: BigDecimal,
    format: Format,
}

/// A quantity that does not match Kubernetes' numeric/unit syntax.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid Kubernetes quantity {0:?}")]
pub struct QuantityParseError(String);

impl Quantity {
    fn new(value: BigDecimal, format: Format) -> Self {
        Self {
            value: value.normalized(),
            format,
        }
    }

    /// Consumes this quantity and returns its Kubernetes wire representation.
    #[must_use]
    pub fn into_string(self) -> String {
        self.to_string()
    }

    /// A common decimal representation for comparing wire values with
    /// different notation families, without floating-point conversion.
    #[must_use]
    pub fn canonical_decimal(&self) -> String {
        self.format_decimal(Format::DecimalSI)
    }

    /// Adds exactly, using the left operand's notation unless it is zero.
    ///
    /// Returns `None` if aligning two nonzero operands would require padding
    /// a coefficient with more than 10,000 decimal zeros.
    #[must_use]
    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        if self.value.is_zero() {
            return Some(rhs);
        }
        if rhs.value.is_zero() {
            return Some(self);
        }
        let scale_gap = self
            .value
            .fractional_digit_count()
            .abs_diff(rhs.value.fractional_digit_count());
        if scale_gap > MAX_ARITHMETIC_SCALE_GAP {
            return None;
        }
        Some(Self::new(self.value + rhs.value, self.format))
    }

    /// Subtracts exactly, with the same notation and alignment rules as
    /// [`Self::checked_add`].
    #[must_use]
    pub fn checked_sub(self, mut rhs: Self) -> Option<Self> {
        rhs.value = -rhs.value;
        self.checked_add(rhs)
    }

    fn format_decimal(&self, format: Format) -> String {
        if self.value.is_zero() {
            return "0".to_string();
        }
        let (coefficient, scale) = self.value.as_bigint_and_exponent();
        let exponent = -scale;
        let group = (exponent.div_euclid(3) * 3).min(MAX_WIRE_EXPONENT_GROUP);
        let mut digits = coefficient.to_string();
        for _ in group..exponent {
            digits.push('0');
        }
        // Values beyond Exa use exponent notation. This preserves their value
        // instead of dropping an unsupported SI suffix in older API servers.
        if !matches!(format, Format::DecimalExponent)
            && let Some((_, suffix)) = DECIMAL_SUFFIXES
                .iter()
                .find(|(exponent, _)| *exponent == group)
        {
            digits.push_str(suffix);
        } else if group != 0 {
            return format!("{digits}e{group}");
        }
        digits
    }
}

impl FromStr for Quantity {
    type Err = QuantityParseError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let invalid = || QuantityParseError(input.to_string());
        let bytes = input.as_bytes();
        let mut end = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
        let start = end;
        while bytes.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        let integer_digits = end - start;
        let mut fractional_digits = 0;
        if bytes.get(end) == Some(&b'.') {
            end += 1;
            let start = end;
            while bytes.get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
            fractional_digits = end - start;
        }
        if integer_digits + fractional_digits == 0 {
            return Err(invalid());
        }
        let mut value = input[..end].parse::<BigDecimal>().map_err(|_| invalid())?;
        let suffix = &input[end..];
        let mut format = if let Some(&(exponent, _)) =
            DECIMAL_SUFFIXES.iter().find(|(_, unit)| *unit == suffix)
        {
            let (coefficient, scale) = value.as_bigint_and_exponent();
            value = BigDecimal::new(coefficient, scale - exponent);
            Format::DecimalSI
        } else if let Some(index) = BINARY_SUFFIXES.iter().position(|unit| *unit == suffix) {
            value *= 1_u64 << ((index + 1) * 10);
            Format::BinarySI
        } else if let Some(exponent) = suffix.strip_prefix(['e', 'E']) {
            let exponent = exponent.parse::<i32>().map_err(|_| invalid())?;
            let (coefficient, scale) = value.as_bigint_and_exponent();
            value = BigDecimal::new(coefficient, scale - i64::from(exponent));
            Format::DecimalExponent
        } else {
            return Err(invalid());
        };

        // with_scale_round's reduction path operates on coefficient digits;
        // even extreme small exponents do not allocate a power of ten.
        if value.as_bigint_and_exponent().1 > 9 {
            value = value.with_scale_round(9, RoundingMode::Up);
        }
        if matches!(format, Format::BinarySI) {
            let max = BigDecimal::from(i64::MAX);
            if value.abs() > max {
                value = if value.is_negative() { -max } else { max };
            }
            if value.abs() < 1 {
                format = Format::DecimalSI;
            }
        }
        Ok(Self::new(value, format))
    }
}

impl fmt::Display for Quantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // BinarySI parsing saturates outside +/-i64::MAX. Emit a binary
        // suffix only when the value can round-trip through that parser.
        // A normalized integer below scale -18 already exceeds i64::MAX
        // in magnitude, so avoid expanding its coefficient in to_i64().
        if matches!(self.format, Format::BinarySI)
            && (-18..=0).contains(&self.value.fractional_digit_count())
            && let Some(value) = self.value.to_i64()
            && value != i64::MIN
        {
            for (index, suffix) in BINARY_SUFFIXES.iter().enumerate().rev() {
                let factor = 1_i64 << ((index + 1) * 10);
                if value != 0 && value % factor == 0 {
                    return write!(f, "{}{suffix}", value / factor);
                }
            }
        }
        f.write_str(&self.format_decimal(self.format))
    }
}

impl PartialEq for Quantity {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl Eq for Quantity {}

impl PartialOrd for Quantity {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Quantity {
    fn cmp(&self, other: &Self) -> Ordering {
        self.value.cmp(&other.value)
    }
}

impl Add for Quantity {
    type Output = Self;

    /// # Panics
    /// Panics if the operands exceed the alignment limit of [`Self::checked_add`].
    fn add(self, rhs: Self) -> Self {
        self.checked_add(rhs)
            .unwrap_or_else(|| panic!("quantity addition exceeds the decimal alignment limit"))
    }
}

impl Sub for Quantity {
    type Output = Self;

    /// # Panics
    /// Panics if the operands exceed the alignment limit of [`Self::checked_sub`].
    fn sub(self, rhs: Self) -> Self {
        self.checked_sub(rhs)
            .unwrap_or_else(|| panic!("quantity subtraction exceeds the decimal alignment limit"))
    }
}

impl<T: Into<i64>> Mul<T> for Quantity {
    type Output = Self;

    fn mul(self, rhs: T) -> Self {
        let scalar: i64 = rhs.into();
        Self::new(self.value * BigDecimal::from(scalar), self.format)
    }
}

impl Default for Quantity {
    fn default() -> Self {
        Self::from(0)
    }
}

macro_rules! from_integer {
    ($($type:ty),* $(,)?) => {$(
        impl From<$type> for Quantity {
            fn from(value: $type) -> Self {
                Self::new(BigDecimal::from(value), Format::DecimalSI)
            }
        }
    )*};
}

from_integer!(i8, i16, i32, i64, i128, u8, u16, u32, u64, u128);

impl From<Quantity> for BigDecimal {
    /// Extracts the exact numeric value and discards the Kubernetes notation.
    fn from(quantity: Quantity) -> Self {
        quantity.value
    }
}

#[cfg(test)]
mod tests;
