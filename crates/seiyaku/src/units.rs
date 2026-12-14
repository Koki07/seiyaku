//! Signed integers in the contract's smallest unit, with explicit arithmetic overflow.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArithmeticOverflow;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Amount(i64);

impl Amount {
    pub const fn from_minor_units(units: i64) -> Self {
        Self(units)
    }

    pub const fn as_minor_units(self) -> i64 {
        self.0
    }

    pub fn checked_add(self, other: Self) -> Result<Self, ArithmeticOverflow> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or(ArithmeticOverflow)
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, ArithmeticOverflow> {
        self.0
            .checked_sub(other.0)
            .map(Self)
            .ok_or(ArithmeticOverflow)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Quantity(i64);

impl Quantity {
    pub const fn from_minor_units(units: i64) -> Self {
        Self(units)
    }

    pub const fn as_minor_units(self) -> i64 {
        self.0
    }

    pub fn checked_add(self, other: Self) -> Result<Self, ArithmeticOverflow> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or(ArithmeticOverflow)
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, ArithmeticOverflow> {
        self.0
            .checked_sub(other.0)
            .map(Self)
            .ok_or(ArithmeticOverflow)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smallest_unit_arithmetic_is_checked() {
        let amount = Amount::from_minor_units;
        assert_eq!(
            amount(5).checked_add(amount(3)).unwrap().as_minor_units(),
            8
        );
        assert_eq!(
            amount(5).checked_sub(amount(3)).unwrap().as_minor_units(),
            2
        );
        assert_eq!(
            amount(i64::MAX).checked_add(amount(1)),
            Err(ArithmeticOverflow)
        );
        assert_eq!(
            amount(i64::MIN).checked_sub(amount(1)),
            Err(ArithmeticOverflow)
        );

        let quantity = Quantity::from_minor_units;
        assert_eq!(
            quantity(3)
                .checked_add(quantity(5))
                .unwrap()
                .as_minor_units(),
            8
        );
        assert_eq!(
            quantity(3)
                .checked_sub(quantity(5))
                .unwrap()
                .as_minor_units(),
            -2
        );
        assert_eq!(
            quantity(i64::MAX).checked_add(quantity(1)),
            Err(ArithmeticOverflow)
        );
        assert_eq!(
            quantity(i64::MIN).checked_sub(quantity(1)),
            Err(ArithmeticOverflow)
        );
    }
}
