use pyo3::types::PyType;

use super::*;

pub(super) fn validate_declared_variant_order(
    py: Python<'_>,
    name: &str,
    ch_type: &ChType,
    declaration_names: &[String],
    origins: Option<&[bool]>,
) -> PyResult<()> {
    if declared_variant_order_matches(py, ch_type).map_err(|err| {
        PyNotImplementedError::new_err(format!(
            "Variant type {ch_type} is not supported by the native encoder: {err}"
        ))
    })? {
        return Ok(());
    }

    // Python fallback encodes the whole block using the original declarations.
    let can_fallback = || -> PyResult<bool> {
        let get_type = py
            .import("clickhouse_connect.datatypes.registry")?
            .getattr("get_from_name")?;
        for (index, declaration) in declaration_names.iter().enumerate() {
            if origins.is_some_and(|flags| flags[index]) || !declaration.contains("Variant") {
                continue;
            }
            let Some(normalized) = parse_ch_type(declaration) else {
                return Ok(false);
            };
            let declared = get_type.call1((declaration,))?.getattr("insert_name")?;
            let normalized = get_type
                .call1((normalized.to_string(),))?
                .getattr("insert_name")?;
            if !declared.eq(normalized)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let message = format!(
        "Rust codec Variant member order differs from the Python codec order for column {name:?}"
    );
    if can_fallback()? {
        return Err(PyNotImplementedError::new_err(message));
    }
    let error_type = py
        .import("clickhouse_connect.driver.exceptions")?
        .getattr("NotSupportedError")?
        .cast_into::<PyType>()?;
    Err(PyErr::from_type(
        error_type,
        (format!(
            "{message}; omit column_types and column_type_names"
        ),),
    ))
}

fn declared_variant_order_matches(py: Python<'_>, ch_type: &ChType) -> PyResult<bool> {
    match ch_type {
        ChType::Variant(alternatives) => {
            let registry = py.import("clickhouse_connect.datatypes.registry")?;
            if registry.getattr_opt("_get_from_server_name")?.is_none() {
                return Ok(true);
            }
            let get_type = registry.getattr("get_from_name")?;
            let py_variant = get_type.call1((ch_type.to_string(),))?;
            if !VariantBuilder::dispatch_matches(&py_variant, &get_type, alternatives)? {
                return Ok(false);
            }
            declared_variant_children_match(py, alternatives)
        }
        ChType::Nullable(inner)
        | ChType::LowCardinality(inner)
        | ChType::Array(inner)
        | ChType::SimpleAggregateFunction { inner, .. } => {
            declared_variant_order_matches(py, inner)
        }
        ChType::Map(key, value) => {
            declared_variant_children_match(py, [key.as_ref(), value.as_ref()])
        }
        ChType::Tuple(members) => {
            declared_variant_children_match(py, members.iter().map(|(_, ty)| ty))
        }
        ChType::Nested(members)
        | ChType::Json {
            typed_paths: members,
            ..
        } => declared_variant_children_match(py, members.iter().map(|(_, ty)| ty)),
        ChType::AggregateFunction { arguments, .. } => {
            declared_variant_children_match(py, arguments)
        }
        _ => Ok(true),
    }
}

fn declared_variant_children_match<'a>(
    py: Python<'_>,
    members: impl IntoIterator<Item = &'a ChType>,
) -> PyResult<bool> {
    for member in members {
        if !declared_variant_order_matches(py, member)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Build a Variant column in one row scan: one discriminator byte per logical
/// row and one strong-reference run per dense alternative. Each alternative is
/// then built once through the existing column fast paths.
pub(super) fn build_variant_column(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    values: &Bound<'_, PyAny>,
    row_count: usize,
) -> PyResult<Column> {
    build_variant_column_with_name(py, name, alternatives, values, row_count, None)
}

pub(super) fn build_geometry_column(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    values: &Bound<'_, PyAny>,
    row_count: usize,
) -> PyResult<Column> {
    build_variant_column_with_name(py, name, alternatives, values, row_count, Some("Geometry"))
}

fn build_variant_column_with_name(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    values: &Bound<'_, PyAny>,
    row_count: usize,
    dispatch_type_name: Option<&str>,
) -> PyResult<Column> {
    let column_values = ColumnValues::new(values, name)?;
    check_row_count(name, &column_values, row_count)?;
    if let Ok(list) = values.cast_exact::<PyList>() {
        return variant_column_from_seq_with_name(
            py,
            name,
            alternatives,
            &ListSeq(list),
            row_count,
            dispatch_type_name,
        );
    }
    if let Ok(tuple) = values.cast_exact::<PyTuple>() {
        return variant_column_from_seq_with_name(
            py,
            name,
            alternatives,
            &TupleSeq(tuple),
            row_count,
            dispatch_type_name,
        );
    }

    let mut builder = VariantBuilder::new(py, name, alternatives, row_count, dispatch_type_name)?;
    for row in 0..row_count {
        let value = column_values.get_item(row)?;
        builder.push_row(&value, row)?;
    }
    builder.finish()
}

/// Variant rows over an exact list/tuple or a flattened container element run.
pub(super) fn variant_column_from_seq<S: FastSeq>(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    seq: &S,
    row_count: usize,
) -> PyResult<Column> {
    variant_column_from_seq_with_name(py, name, alternatives, seq, row_count, None)
}

pub(super) fn geometry_column_from_seq<S: FastSeq>(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    seq: &S,
    row_count: usize,
) -> PyResult<Column> {
    variant_column_from_seq_with_name(py, name, alternatives, seq, row_count, Some("Geometry"))
}

fn variant_column_from_seq_with_name<S: FastSeq>(
    py: Python<'_>,
    name: &str,
    alternatives: &[ChType],
    seq: &S,
    row_count: usize,
    dispatch_type_name: Option<&str>,
) -> PyResult<Column> {
    let mut builder = VariantBuilder::new(py, name, alternatives, row_count, dispatch_type_name)?;
    check_not_resized(seq, name, row_count)?;
    for row in 0..row_count {
        // SAFETY: row < row_count, which the caller checked against seq.size().
        // A strong reference protects the value while the builder retains its
        // selected payload in an alternative run.
        let value = unsafe { seq.item(row)? }.into_bound(py);
        let ran_python = builder.push_row(&value, row)?;
        if ran_python {
            // Dispatch that ran Python (subclass attribute access or a
            // str-subclass name lookup) can resize the source. Drop the
            // temporary strong reference first so a finalizer cannot resize
            // it after this validation.
            drop(value);
            check_not_resized(seq, name, row_count)?;
        }
    }
    builder.finish()
}

/// The driver Variant instance's dispatch tables, resolved once per column.
struct VariantDispatch<'py> {
    /// Snapshot of `_python_map`: one strong type-object reference and its
    /// discriminator per unambiguous alternative.
    types: Vec<(Py<PyAny>, u8)>,
    name_index: Bound<'py, PyDict>,
    typed_variant_type: Bound<'py, PyAny>,
}

/// Per-column Variant dispatch state. The driver's `_python_map` and
/// `_name_index` provide exact-type inference and explicit `typed_variant`
/// dispatch in the encoded member order.
struct VariantBuilder<'a, 'py> {
    py: Python<'py>,
    name: &'a str,
    alternatives: &'a [ChType],
    type_name: String,
    dispatch: VariantDispatch<'py>,
    discriminators: Vec<u8>,
    values: Vec<FlatRefs>,
    /// Explicit tag names already resolved through `_name_index`, with their
    /// discriminators. Rows reuse the same exact-str tag objects, so a pointer
    /// compare replaces the dict lookup. The strong references keep each
    /// cached name alive, so a cached pointer can never be a freed-and-reused
    /// address; exact-str-only entries mean the hit path runs no Python code.
    tag_cache: Vec<(Py<PyAny>, usize)>,
}

impl<'a, 'py> VariantBuilder<'a, 'py> {
    fn new(
        py: Python<'py>,
        name: &'a str,
        alternatives: &'a [ChType],
        row_count: usize,
        dispatch_type_name: Option<&str>,
    ) -> PyResult<Self> {
        let type_name = dispatch_type_name
            .map(str::to_owned)
            .unwrap_or_else(|| ChType::Variant(alternatives.to_vec()).to_string());
        // Driver lookup errors allow codec fallback. An order mismatch
        // must fail the insert.
        let dispatch = Self::driver_dispatch(py, &type_name, alternatives)
            .map_err(|err| {
                PyNotImplementedError::new_err(format!(
                    "Variant type {type_name} is not supported by the native encoder: {err}"
                ))
            })?
            .ok_or_else(|| {
                PyValueError::new_err(format!(
                    "the installed clickhouse-connect driver cannot preserve the Variant member order for {type_name}"
                ))
            })?;
        Ok(Self {
            py,
            name,
            alternatives,
            type_name,
            dispatch,
            discriminators: Vec::with_capacity(row_count),
            values: alternatives.iter().map(|_| FlatRefs::default()).collect(),
            tag_cache: Vec::new(),
        })
    }

    /// Resolve the driver's cached Variant instance and snapshot its dispatch
    /// tables.
    fn driver_dispatch(
        py: Python<'py>,
        type_name: &str,
        alternatives: &[ChType],
    ) -> PyResult<Option<VariantDispatch<'py>>> {
        let registry = py.import("clickhouse_connect.datatypes.registry")?;
        let py_variant = if let Some(get_type) = registry.getattr_opt("_get_from_server_name")? {
            get_type.call1((type_name,))?
        } else {
            let get_type = registry.getattr("get_from_name")?;
            let py_variant = get_type.call1((type_name,))?;
            if !Self::dispatch_matches(&py_variant, &get_type, alternatives)? {
                return Ok(None);
            }
            py_variant
        };
        let python_map = py_variant.getattr("_python_map")?.cast_into::<PyDict>()?;
        #[cfg(Py_GIL_DISABLED)]
        let python_map = python_map.copy()?;
        let name_index = py_variant.getattr("_name_index")?.cast_into::<PyDict>()?;
        #[cfg(Py_GIL_DISABLED)]
        let name_index = name_index.copy()?;
        let typed_variant_type = py
            .import("clickhouse_connect.datatypes.dynamic")?
            .getattr("TypedVariant")?;
        let mut types = Vec::with_capacity(python_map.len());
        for (key, value) in python_map.iter() {
            // SAFETY: value is a live dict value kept alive by its Bound.
            // PyLong_AsSize_t raises TypeError on a non-int without running
            // Python code.
            let index = unsafe { ffi::PyLong_AsSize_t(value.as_ptr()) };
            if index == usize::MAX && unsafe { !ffi::PyErr_Occurred().is_null() } {
                return Err(PyErr::fetch(py));
            }
            let discriminator = u8::try_from(index)
                .ok()
                .filter(|&d| usize::from(d) < alternatives.len())
                .ok_or_else(|| PyValueError::new_err("Variant dispatch index is out of range"))?;
            types.push((key.unbind(), discriminator));
        }
        Ok(Some(VariantDispatch {
            types,
            name_index,
            typed_variant_type,
        }))
    }

    fn dispatch_matches(
        py_variant: &Bound<'py, PyAny>,
        get_type: &Bound<'py, PyAny>,
        alternatives: &[ChType],
    ) -> PyResult<bool> {
        let members = py_variant.getattr("element_types")?.cast_into::<PyList>()?;
        if members.len() != alternatives.len() {
            return Ok(false);
        }
        for (index, alternative) in alternatives.iter().enumerate() {
            let expected_name = get_type
                .call1((alternative.to_string(),))?
                .getattr("name")?;
            let actual_name = members.get_item(index)?.getattr("name")?;
            if !actual_name.eq(expected_name)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Select and retain one row. The boolean reports whether successful
    /// dispatch ran Python code, so borrowed-sequence callers only pay for a
    /// resize check when it did.
    fn push_row(&mut self, value: &Bound<'py, PyAny>, row: usize) -> PyResult<bool> {
        if value.is_none() {
            self.discriminators.push(u8::MAX);
            return Ok(false);
        }

        // SAFETY: value is a live Python object. Reading its type pointer and
        // comparing it against snapshot pointers cannot invoke user Python
        // code.
        let value_type = unsafe { ffi::Py_TYPE(value.as_ptr()) }.cast::<ffi::PyObject>();
        if value_type == self.dispatch.typed_variant_type.as_ptr()
            && unsafe { ffi::PyTuple_GET_SIZE(value.as_ptr()) } == 2
        {
            // Exact two-slot namedtuple layout: slots 0/1 are direct reads.
            // An exact instance with any other size falls through to the safe
            // attribute path below.
            let payload = unsafe {
                Bound::from_borrowed_ptr(self.py, ffi::PyTuple_GET_ITEM(value.as_ptr(), 0))
            };
            let explicit_name = unsafe {
                Bound::from_borrowed_ptr(self.py, ffi::PyTuple_GET_ITEM(value.as_ptr(), 1))
            };
            return self.push_explicit(&payload, &explicit_name, row);
        }

        if let Some(discriminator) =
            self.dispatch.types.iter().find_map(|(key, discriminator)| {
                (value_type == key.as_ptr()).then_some(*discriminator)
            })
        {
            self.push_selected(usize::from(discriminator), value)?;
            return Ok(false);
        }

        // A dispatch miss checks for a TypedVariant subtype before failing.
        let is_typed_variant = unsafe {
            ffi::PyObject_TypeCheck(
                value.as_ptr(),
                self.dispatch
                    .typed_variant_type
                    .as_ptr()
                    .cast::<ffi::PyTypeObject>(),
            ) != 0
        };
        if is_typed_variant {
            // A subclass (or a mis-sized exact instance) is not guaranteed to
            // have the base tuple's physical two-slot layout. Match Python's
            // isinstance policy through safe attribute reads; the outer
            // sequence path rechecks resize after this call because these
            // lookups may execute Python.
            let payload = value.getattr("value")?;
            let explicit_name = value.getattr("type_name")?;
            self.push_explicit(&payload, &explicit_name, row)?;
            return Ok(true);
        }

        Err(PyValueError::new_err(format!(
            "column {:?} row {row} cannot map Python type {} to any member of {}",
            self.name,
            python_type_name(value.as_ptr()),
            self.type_name
        )))
    }

    /// Push an explicitly-tagged row. The boolean reports whether the name
    /// lookup may have run Python code (a str-subclass name's `__hash__` and
    /// `__eq__` run during the dict lookup).
    fn push_explicit(
        &mut self,
        payload: &Bound<'py, PyAny>,
        explicit_name: &Bound<'py, PyAny>,
        row: usize,
    ) -> PyResult<bool> {
        if unsafe { ffi::PyUnicode_Check(explicit_name.as_ptr()) } == 0 {
            return Err(PyValueError::new_err(format!(
                "column {:?} row {row} typed Variant name must be a str",
                self.name
            )));
        }
        let ran_python = unsafe { ffi::PyUnicode_CheckExact(explicit_name.as_ptr()) } == 0;
        if !ran_python {
            if let Some(&(_, discriminator)) = self
                .tag_cache
                .iter()
                .find(|(cached, _)| cached.as_ptr() == explicit_name.as_ptr())
            {
                self.push_selected(discriminator, payload)?;
                return Ok(false);
            }
        }
        let discriminator =
            unsafe { dict_index(&self.dispatch.name_index, explicit_name.as_ptr())? }.ok_or_else(
                || {
                    let rendered = explicit_name
                        .extract::<String>()
                        .unwrap_or_else(|_| "<invalid>".to_string());
                    PyValueError::new_err(format!(
                        "column {:?} row {row} type {rendered:?} is not a member of {}",
                        self.name, self.type_name
                    ))
                },
            )?;
        // Bound so a column with many distinct exact-str tag objects cannot
        // grow an unbounded linear scan; misses fall back to the dict lookup.
        if !ran_python && self.tag_cache.len() < 16 {
            self.tag_cache
                .push((explicit_name.clone().unbind(), discriminator));
        }
        self.push_selected(discriminator, payload)?;
        Ok(ran_python)
    }

    fn push_selected(&mut self, discriminator: usize, payload: &Bound<'py, PyAny>) -> PyResult<()> {
        let discriminator = u8::try_from(discriminator).map_err(|_| {
            PyValueError::new_err("internal error: Variant discriminator exceeds UInt8 range")
        })?;
        if usize::from(discriminator) >= self.values.len() {
            return Err(PyValueError::new_err(
                "internal error: Variant dispatch index is out of range",
            ));
        }
        self.discriminators.push(discriminator);
        self.values[usize::from(discriminator)].push_ref(payload);
        Ok(())
    }

    fn finish(self) -> PyResult<Column> {
        let mut children = Vec::with_capacity(self.alternatives.len());
        for (alternative_index, (alternative, values)) in
            self.alternatives.iter().zip(&self.values).enumerate()
        {
            children.push(
                build_element_column(self.py, self.name, alternative, &values.ptrs).map_err(
                    |err| {
                        remap_variant_child_err(
                            self.py,
                            self.name,
                            &self.discriminators,
                            alternative_index,
                            err,
                        )
                    },
                )?,
            );
        }
        let variant = VariantColumn::try_new(&self.discriminators, children).map_err(|err| {
            PyValueError::new_err(format!(
                "column {:?} has an invalid Variant layout: {err}",
                self.name
            ))
        })?;
        Ok(Column::Variant(variant))
    }
}

/// Borrow a non-negative Python integer index from an exact dict lookup.
///
/// # Safety
///
/// `key` must be a live Python object and the GIL must be held.
unsafe fn dict_index(dict: &Bound<'_, PyDict>, key: *mut ffi::PyObject) -> PyResult<Option<usize>> {
    let value = ffi::PyDict_GetItemWithError(dict.as_ptr(), key);
    if value.is_null() {
        if ffi::PyErr_Occurred().is_null() {
            return Ok(None);
        }
        return Err(PyErr::fetch(dict.py()));
    }
    let index = ffi::PyLong_AsSize_t(value);
    if index == usize::MAX && !ffi::PyErr_Occurred().is_null() {
        return Err(PyErr::fetch(dict.py()));
    }
    Ok(Some(index))
}

/// Exact CPython type name without allocating or invoking Python code.
pub(super) fn python_type_name(value: *mut ffi::PyObject) -> String {
    // SAFETY: value is live and tp_name is a NUL-terminated string owned by its
    // type for at least the lifetime of the object.
    unsafe { std::ffi::CStr::from_ptr((*ffi::Py_TYPE(value)).tp_name) }
        .to_string_lossy()
        .into_owned()
}

/// Default placeholder Python object for a null `Nullable(Tuple)` row's
/// element, matching the wire defaults the server writes for null rows.
pub(super) fn default_pyobject(py: Python<'_>, ch_type: &ChType) -> PyResult<Py<PyAny>> {
    if let Some(delegate) = ch_type.physical_delegate() {
        return default_pyobject(py, &delegate);
    }
    Ok(match ch_type {
        // A Dynamic placeholder stays None; the String insert path renders it
        // as the literal "NULL".
        ChType::Nullable(_) | ChType::Variant(_) | ChType::Dynamic { .. } => py.None(),
        ChType::LowCardinality(inner) => default_pyobject(py, inner)?,
        ChType::Nothing => py.None(),
        ChType::Bool => PyBool::new(py, false).to_owned().into_any().unbind(),
        ChType::String | ChType::FixedString(_) => PyString::new(py, "").into_any().unbind(),
        ChType::QBit { dimension, .. } => PyList::new(py, std::iter::repeat_n(0.0, *dimension))?
            .into_any()
            .unbind(),
        ChType::Array(_) => PyList::empty(py).into_any().unbind(),
        ChType::Map(..) => PyDict::new(py).into_any().unbind(),
        ChType::Json { .. } => PyDict::new(py).into_any().unbind(),
        ChType::Tuple(elements) => {
            let defaults = elements
                .iter()
                .map(|(_, element_type)| default_pyobject(py, element_type))
                .collect::<PyResult<Vec<_>>>()?;
            PyTuple::new(py, defaults)?.into_any().unbind()
        }
        ChType::AggregateFunction { .. } => {
            return Err(PyNotImplementedError::new_err(
                "null Nullable(Tuple(...)) rows containing AggregateFunction are unsupported until the core provides a canonical placeholder state",
            ));
        }
        // Every remaining scalar accepts a raw 0 (epoch units, enum code,
        // integer UUID/IP forms, Decimal("0")).
        _ => 0i64.into_pyobject(py)?.into_any().unbind(),
    })
}
