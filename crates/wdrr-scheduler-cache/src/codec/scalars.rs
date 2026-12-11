//! Cache-only adapters keep serde out of transport-neutral core contracts.
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::time::{Duration, SystemTime};
use wdrr_scheduler_core::*;

pub(super) trait CacheIdentifier: Sized {
    fn text(&self) -> &str;
    fn parse(value: String) -> Option<Self>;
}
macro_rules! identifiers {($($ty:ty),+)=>{$(impl CacheIdentifier for $ty {
    fn text(&self)->&str {self.as_str()}
    fn parse(value:String)->Option<Self> {Self::new(value).ok()}
})+};}
identifiers!(
    NamespaceId,
    TenantId,
    ProviderId,
    EffectiveUserId,
    DisplayAlias,
    CoordinatorId,
    JobId
);
pub(super) mod identifier {
    use super::*;
    pub fn serialize<T: CacheIdentifier, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(v.text())
    }
    pub fn deserialize<'de, T: CacheIdentifier, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
        T::parse(String::deserialize(d)?).ok_or_else(|| D::Error::custom("invalid identifier"))
    }
}
pub(super) mod optional_identifier {
    use super::*;
    pub fn serialize<T: CacheIdentifier, S: Serializer>(
        v: &Option<T>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        v.as_ref().map(CacheIdentifier::text).serialize(s)
    }
    pub fn deserialize<'de, T: CacheIdentifier, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<T>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|s| T::parse(s).ok_or_else(|| D::Error::custom("invalid identifier")))
            .transpose()
    }
}
fn parse_number<E: Error>(v: &str) -> Result<u64, E> {
    let value = v
        .parse::<u64>()
        .map_err(|_| E::custom("invalid decimal integer"))?;
    if value.to_string() != v {
        return Err(E::custom("noncanonical decimal integer"));
    }
    Ok(value)
}
pub(super) mod number {
    use super::*;
    pub fn serialize<S: Serializer>(v: &u64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        parse_number(&String::deserialize(d)?)
    }
}
pub(super) mod optional_number {
    use super::*;
    pub fn serialize<S: Serializer>(v: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
        v.map(|v| v.to_string()).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|s| parse_number(&s))
            .transpose()
    }
}
pub(super) mod optional_fence {
    use super::*;
    pub fn serialize<S: Serializer>(v: &Option<SchedulerFence>, s: S) -> Result<S::Ok, S::Error> {
        v.map(|v| v.get().to_string()).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<SchedulerFence>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|s| {
                SchedulerFence::new(parse_number(&s)?)
                    .map_err(|_| D::Error::custom("invalid fence"))
            })
            .transpose()
    }
}
pub(super) mod time {
    use super::*;
    pub fn serialize<S: Serializer>(v: &SystemTime, s: S) -> Result<S::Ok, S::Error> {
        let nanos = match v.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        s.serialize_str(&nanos.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SystemTime, D::Error> {
        let text = String::deserialize(d)?;
        let nanos = text
            .parse::<i128>()
            .map_err(|_| D::Error::custom("invalid timestamp"))?;
        if nanos.to_string() != text {
            return Err(D::Error::custom("noncanonical timestamp"));
        }
        let magnitude = nanos.unsigned_abs();
        let seconds = u64::try_from(magnitude / 1_000_000_000)
            .map_err(|_| D::Error::custom("timestamp exceeds bounds"))?;
        let duration = Duration::new(seconds, (magnitude % 1_000_000_000) as u32);
        (if nanos < 0 {
            SystemTime::UNIX_EPOCH.checked_sub(duration)
        } else {
            SystemTime::UNIX_EPOCH.checked_add(duration)
        })
        .ok_or_else(|| D::Error::custom("timestamp exceeds bounds"))
    }
}
#[derive(Serialize, Deserialize)]
struct Time(#[serde(with = "time")] SystemTime);
pub(super) mod optional_time {
    use super::*;
    pub fn serialize<S: Serializer>(v: &Option<SystemTime>, s: S) -> Result<S::Ok, S::Error> {
        v.map(Time).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<SystemTime>, D::Error> {
        Ok(Option::<Time>::deserialize(d)?.map(|v| v.0))
    }
}
pub(super) trait CacheInterval: Sized {
    fn interval(&self) -> Duration;
    fn from_interval(value: Duration) -> Option<Self>;
}
macro_rules! intervals {($($ty:ty),+)=>{$(impl CacheInterval for $ty {
    fn interval(&self)->Duration {self.start_interval()}
    fn from_interval(value:Duration)->Option<Self> {Self::new(value).ok()}
})+};}
intervals!(ProviderRateLimit, UserRateLimit);
pub(super) mod interval {
    use super::*;
    pub fn serialize<T: CacheInterval, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.interval().as_micros().to_string())
    }
    pub fn deserialize<'de, T: CacheInterval, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
        T::from_interval(Duration::from_micros(parse_number(&String::deserialize(
            d,
        )?)?))
        .ok_or_else(|| D::Error::custom("invalid interval"))
    }
}
pub(super) mod interval_duration {
    use super::*;
    pub fn serialize<S: Serializer>(v: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.as_micros().to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let v = parse_number(&String::deserialize(d)?)?;
        if v == 0 || v > i64::MAX as u64 {
            return Err(D::Error::custom("invalid interval"));
        }
        Ok(Duration::from_micros(v))
    }
}
pub(super) trait PositiveInteger: Sized {
    fn number(&self) -> u32;
    fn from_number(v: u32) -> Option<Self>;
}
macro_rules! positive {($($ty:ty),+)=>{$(impl PositiveInteger for $ty {
    fn number(&self)->u32 {self.get()}
    fn from_number(v:u32)->Option<Self> {Self::new(v).ok()}
})+};}
positive!(Weight, JobCost);
pub(super) mod positive {
    use super::*;
    pub fn serialize<T: PositiveInteger, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u32(v.number())
    }
    pub fn deserialize<'de, T: PositiveInteger, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
        T::from_number(u32::deserialize(d)?)
            .ok_or_else(|| D::Error::custom("invalid positive integer"))
    }
}
