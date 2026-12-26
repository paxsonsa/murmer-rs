//! Python values to MessagePack and back, for calls to Rust actors.

use std::fmt;

use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple,
};
use serde::de::{DeserializeSeed, Deserializer, Error as _, MapAccess, SeqAccess, Visitor};
use serde::ser::{Error as _, Serialize, Serializer};

use crate::MurmerError;

/// How deep lists and dicts can nest. Without a limit, a list that contains
/// itself would overflow the stack.
const MAX_DEPTH: usize = 128;

/// Encode a tuple of positional arguments or a dict of keyword arguments.
#[pyfunction]
pub fn pack<'py>(py: Python<'py>, args: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
    let packed = rmp_serde::to_vec(&ToRust(args, MAX_DEPTH))
        .map_err(|e| PyTypeError::new_err(e.to_string()))?;
    Ok(PyBytes::new(py, &packed))
}

/// Decode a value that came from Rust.
#[pyfunction]
pub fn unpack<'py>(py: Python<'py>, packed: &[u8]) -> PyResult<Bound<'py, PyAny>> {
    let mut decoder = rmp_serde::Deserializer::from_read_ref(packed);
    decoder.set_max_depth(MAX_DEPTH);
    FromRust(py)
        .deserialize(&mut decoder)
        .map_err(|e| MurmerError::new_err(format!("can't read the reply: {e}")))
}

/// A Python value, and how many more levels it may nest.
struct ToRust<'py>(Bound<'py, PyAny>, usize);

impl Serialize for ToRust<'_> {
    fn serialize<S: Serializer>(&self, out: S) -> Result<S::Ok, S::Error> {
        let Self(value, depth) = self;
        let Some(depth) = depth.checked_sub(1) else {
            return Err(S::Error::custom(format!(
                "can't send lists and dicts nested more than {MAX_DEPTH} deep"
            )));
        };

        if value.is_none() {
            out.serialize_unit()
        } else if let Ok(value) = value.cast::<PyBool>() {
            // Before `int`, because a Python bool is an int too.
            out.serialize_bool(value.is_true())
        } else if value.is_instance_of::<PyInt>() {
            if let Ok(value) = value.extract::<i64>() {
                out.serialize_i64(value)
            } else if let Ok(value) = value.extract::<u64>() {
                out.serialize_u64(value)
            } else {
                Err(S::Error::custom(
                    "can't send an int that needs over 64 bits",
                ))
            }
        } else if let Ok(value) = value.cast::<PyFloat>() {
            out.serialize_f64(value.value())
        } else if let Ok(value) = value.cast::<PyString>() {
            out.serialize_str(value.to_str().map_err(S::Error::custom)?)
        } else if let Ok(value) = value.cast::<PyBytes>() {
            out.serialize_bytes(value.as_bytes())
        } else if let Ok(value) = value.cast::<PyByteArray>() {
            out.serialize_bytes(&value.to_vec())
        } else if let Ok(value) = value.cast::<PyList>() {
            out.collect_seq(value.iter().map(|item| ToRust(item, depth)))
        } else if let Ok(value) = value.cast::<PyTuple>() {
            out.collect_seq(value.iter().map(|item| ToRust(item, depth)))
        } else if let Ok(value) = value.cast::<PyDict>() {
            let items = value.iter();
            out.collect_map(items.map(|(k, v)| (ToRust(k, depth), ToRust(v, depth))))
        } else {
            let name = value.get_type().name().map_err(S::Error::custom)?;
            Err(S::Error::custom(format!(
                "can't send a {name} to a Rust actor"
            )))
        }
    }
}

#[derive(Clone, Copy)]
struct FromRust<'py>(Python<'py>);

impl<'de, 'py> DeserializeSeed<'de> for FromRust<'py> {
    type Value = Bound<'py, PyAny>;

    fn deserialize<D: Deserializer<'de>>(self, value: D) -> Result<Self::Value, D::Error> {
        value.deserialize_any(self)
    }
}

impl<'py> FromRust<'py> {
    fn value<E: serde::de::Error>(
        self,
        value: impl IntoPyObjectExt<'py>,
    ) -> Result<Bound<'py, PyAny>, E> {
        value.into_bound_py_any(self.0).map_err(E::custom)
    }
}

impl<'de, 'py> Visitor<'de> for FromRust<'py> {
    type Value = Bound<'py, PyAny>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("something Python has a type for")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        self.value(self.0.None())
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
        self.value(value)
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        self.value(value)
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        self.value(value)
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        self.value(value)
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        self.value(value)
    }

    fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Self::Value, E> {
        self.value(PyBytes::new(self.0, value))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Self::Value, A::Error> {
        let list = PyList::empty(self.0);
        while let Some(item) = items.next_element_seed(self)? {
            list.append(item).map_err(A::Error::custom)?;
        }
        Ok(list.into_any())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut items: A) -> Result<Self::Value, A::Error> {
        let dict = PyDict::new(self.0);
        while let Some((key, value)) = items.next_entry_seed(self, self)? {
            // A list can't be a key in Python, but a Rust tuple can be one.
            let key = match key.cast::<PyList>() {
                Ok(list) => list.to_tuple().into_any(),
                Err(_) => key,
            };
            dict.set_item(key, value).map_err(A::Error::custom)?;
        }
        Ok(dict.into_any())
    }
}
