use conduwuit::{Result, smallvec::SmallVec};

use crate::{
	dbkey::{DbDe, DbKey},
	de, ser,
};

pub type KeyVal<'a, K = Vec<Byte>, V = Vec<Byte>> = (Key<'a, K>, Val<'a, V>);
pub type Key<'a, T = Vec<Byte>> = T;
pub type Val<'a, T = Vec<Byte>> = T;

pub type KeyBuf = KeyBuffer;
pub type ValBuf = ValBuffer;

pub type KeyBuffer<const CAP: usize = KEY_STACK_CAP> = Buffer<CAP>;
pub type ValBuffer<const CAP: usize = VAL_STACK_CAP> = Buffer<CAP>;
pub type Buffer<const CAP: usize = DEF_STACK_CAP> = SmallVec<[Byte; CAP]>;

pub type Slice = [Byte];
pub type Byte = u8;

pub const KEY_STACK_CAP: usize = 128;
pub const VAL_STACK_CAP: usize = 512;
pub const DEF_STACK_CAP: usize = KEY_STACK_CAP;

#[inline]
pub fn serialize_key<T>(val: T) -> Result<KeyBuf>
where
	T: DbKey,
{
	ser::serialize_to::<KeyBuf, _>(val)
}

#[inline]
pub fn serialize_val<T>(val: T) -> Result<ValBuf>
where
	T: DbKey,
{
	ser::serialize_to::<ValBuf, _>(val)
}

#[inline]
pub(crate) fn _expect_deserialize<K, V>(kv: Result<KeyVal<'static>>) -> KeyVal<'static, K, V>
where
	K: crate::dbkey::DbDeOwned,
	V: crate::dbkey::DbDeOwned,
{
	result_deserialize(kv).expect("failed to deserialize result key/val")
}

#[inline]
pub(crate) fn _expect_deserialize_key<K>(key: Result<Key<'static>>) -> Key<'static, K>
where
	K: crate::dbkey::DbDeOwned,
{
	result_deserialize_key(key).expect("failed to deserialize result key")
}

/// Deserializes an owned raw record. The returned key and value may not borrow
/// from the record, so the record can be freed as soon as the item is consumed.
#[inline]
pub(crate) fn result_deserialize<K, V>(
	kv: Result<KeyVal<'static>>,
) -> Result<KeyVal<'static, K, V>>
where
	K: crate::dbkey::DbDeOwned,
	V: crate::dbkey::DbDeOwned,
{
	let (key, val) = kv?;
	Ok((de::from_slice::<K>(&key)?, de::from_slice::<V>(&val)?))
}

#[inline]
pub(crate) fn result_deserialize_key<K>(key: Result<Key<'static>>) -> Result<Key<'static, K>>
where
	K: crate::dbkey::DbDeOwned,
{
	let key = key?;
	de::from_slice::<K>(&key)
}

#[inline]
pub fn deserialize<'a, K, V>(kv: (&'a [u8], &'a [u8])) -> Result<KeyVal<'a, K, V>>
where
	K: DbDe<'a>,
	V: DbDe<'a>,
{
	Ok((deserialize_key::<K>(kv.0)?, deserialize_val::<V>(kv.1)?))
}

#[inline]
pub fn deserialize_key<'a, K>(key: &'a [u8]) -> Result<Key<'a, K>>
where
	K: DbDe<'a>,
{
	de::from_slice::<K>(key)
}

#[inline]
pub fn deserialize_val<'a, V>(val: &'a [u8]) -> Result<Val<'a, V>>
where
	V: DbDe<'a>,
{
	de::from_slice::<V>(val)
}

#[inline]
pub fn key<K, V>(kv: KeyVal<'_, K, V>) -> Key<'_, K> { kv.0 }

#[inline]
pub fn val<K, V>(kv: KeyVal<'_, K, V>) -> Val<'_, V> { kv.1 }
