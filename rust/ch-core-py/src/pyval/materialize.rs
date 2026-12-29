use ch_core_rs::column::{ArrayColumn, PrimitiveColumn};

use super::*;

/// Call the leaf policy and transfer its result into the sink.
///
/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
pub(super) unsafe fn apply_materializer<'py, S>(
    py: Python<'py>,
    materializer: &Bound<'py, PyAny>,
    type_name: &str,
    values: &Bound<'py, PyAny>,
    rows: usize,
    storage: &str,
    sink: &mut S,
) -> PyResult<()>
where
    S: FnMut(usize, *mut ffi::PyObject),
{
    let converted = materializer.call1((type_name, values, storage))?;
    let wrong_count = || {
        PyValueError::new_err(
            "Malformed payload: leaf_materializer returned the wrong number of values",
        )
    };
    if converted.len()? != rows {
        return Err(wrong_count());
    }
    let ptr = converted.as_ptr();
    // Safety: converted keeps the object alive for the type check.
    if ffi::PyList_CheckExact(ptr) != 0 {
        for index in 0..rows {
            #[cfg(not(Py_GIL_DISABLED))]
            let item = {
                // A parent sink can release objects and run Python finalizers.
                // Safety: ptr is an exact list protected by the GIL.
                if ffi::PyList_GET_SIZE(ptr) != rows as ffi::Py_ssize_t {
                    return Err(wrong_count());
                }
                // Safety: the GIL protects this exact list and its checked length.
                let item = ffi::PyList_GET_ITEM(ptr, index as ffi::Py_ssize_t);
                ffi::Py_INCREF(item);
                item
            };
            #[cfg(Py_GIL_DISABLED)]
            let item = {
                // Safety: ptr is a live exact list and GetItemRef returns an owned reference.
                let item = ffi::PyList_GetItemRef(ptr, index as ffi::Py_ssize_t);
                if item.is_null() {
                    drop(PyErr::fetch(py));
                    return Err(wrong_count());
                }
                item
            };
            sink(index, item);
        }
        // Safety: ptr is a live exact list. PyList_Size also supports free-threaded builds.
        if ffi::PyList_Size(ptr) != rows as ffi::Py_ssize_t {
            return Err(wrong_count());
        }
        return Ok(());
    }
    // Safety: converted retains its type and is attached to Python.
    let tp = ffi::Py_TYPE(ptr);
    // A heap type's __iter__ can delegate to another sequence.
    // Safety: ptr and tp are live. Python 3.10 supports PyType_GetSlot on static types.
    let default_iter = ffi::PySequence_Check(ptr) != 0
        && (ffi::PyType_GetSlot(tp, ffi::Py_tp_iter).is_null()
            || (ffi::PyType_GetFlags(tp) & ffi::Py_TPFLAGS_HEAPTYPE == 0 && {
                let probe = converted.try_iter()?;
                ffi::PySeqIter_Check(probe.as_ptr()) != 0
            }));
    if default_iter {
        for index in 0..rows {
            // Safety: converted is alive and GetItem returns an owned reference.
            let item = ptr_to_result(py, ffi::PySequence_GetItem(ptr, index as ffi::Py_ssize_t))?;
            sink(index, item);
        }
        return Ok(());
    }
    let mut count = 0;
    for item in converted.try_iter()? {
        let item = item?;
        if count == rows {
            return Err(wrong_count());
        }
        sink(count, item.into_ptr());
        count += 1;
    }
    if count != rows {
        return Err(wrong_count());
    }
    Ok(())
}

/// Collect raw temporal ticks for the leaf policy.
///
/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
unsafe fn fill_native_values<'py, S>(
    py: Python<'py>,
    col: &Column,
    ctx: &ColumnCtx<'py>,
    rows: usize,
    sink: &mut S,
) -> PyResult<()>
where
    S: FnMut(usize, *mut ffi::PyObject),
{
    match col {
        Column::Date(column) => fill_ticks(py, column, rows, sink),
        Column::Date32(column) => fill_ticks(py, column, rows, sink),
        Column::DateTime(column) => fill_ticks(py, column, rows, sink),
        Column::DateTime64(column) => fill_ticks(py, column, rows, sink),
        _ => fill_column_values(py, col, ctx, rows, sink),
    }
}

/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
unsafe fn fill_ticks<T, S>(
    py: Python<'_>,
    column: &PrimitiveColumn<T>,
    rows: usize,
    sink: &mut S,
) -> PyResult<()>
where
    T: Copy + Into<i64>,
    S: FnMut(usize, *mut ffi::PyObject),
{
    let values = column.values.get(..rows).ok_or_else(|| {
        PyValueError::new_err("Malformed payload: Temporal column has too few values")
    })?;
    // Safety: the Python token is attached and the constructor returns a new reference or null.
    fixed::fill_prim(
        py,
        values,
        column.validity.as_ref(),
        |value| ffi::PyLong_FromLongLong(value.into()),
        sink,
    )
}

/// Collect natively built cells. Not generic, so each parent sink reuses one copy.
///
/// # Safety
///
/// The attached Python token must be held and `col` must hold `rows` cells.
unsafe fn native_values<'py>(
    py: Python<'py>,
    col: &Column,
    ctx: &ColumnCtx<'py>,
    rows: usize,
) -> PyResult<Vec<Py<PyAny>>> {
    let mut values = Vec::with_capacity(rows);
    let mut collect = |_: usize, item| {
        // Safety: fill_column_values transfers one owned reference per cell.
        values.push(Bound::from_owned_ptr(py, item).unbind());
    };
    fill_native_values(py, col, ctx, rows, &mut collect)?;
    Ok(values)
}

/// Convert each dictionary slot, excluding an unused null slot.
///
/// # Safety
///
/// The attached Python token must be held.
unsafe fn dictionary_values<'py>(
    py: Python<'py>,
    dictionary: &DictionaryColumn,
    ctx: &ColumnCtx<'py>,
    materializer: &Bound<'py, PyAny>,
    type_name: &str,
    skip_null: usize,
) -> PyResult<Vec<Py<PyAny>>> {
    let slots = dictionary.values.len();
    let mut raw = native_values(py, &dictionary.values, ctx, slots)?;
    if dictionary.validity.is_some() && skip_null == 0 {
        // Nullable dictionaries map every null row to slot zero.
        let first = raw.first_mut().ok_or_else(lc_index_err)?;
        *first = py.None();
    }
    let raw = PyList::new(py, raw.into_iter().skip(skip_null))?;
    let slots = raw.len();
    let mut values = Vec::with_capacity(slots);
    let mut collect = |_: usize, item| {
        // Safety: apply_materializer transfers an owned reference for each slot.
        values.push(Bound::from_owned_ptr(py, item).unbind());
    };
    if slots != 0 {
        apply_materializer(
            py,
            materializer,
            type_name,
            raw.as_any(),
            slots,
            "native",
            &mut collect,
        )?;
    }
    Ok(values)
}

/// Convert a typed flat leaf before its parent is assembled.
///
/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
pub(super) unsafe fn fill_leaf<'py, S>(
    py: Python<'py>,
    col: &Column,
    ctx: &ColumnCtx<'py>,
    rows: usize,
    materializer: &Bound<'py, PyAny>,
    sink: &mut S,
) -> PyResult<()>
where
    S: FnMut(usize, *mut ffi::PyObject),
{
    let type_name = ctx
        .type_name
        .as_deref()
        .ok_or_else(|| ctx_missing("leaf"))?;
    if let Column::Dictionary(dictionary) = col {
        let indices = dictionary.indices.get(..rows).ok_or_else(lc_index_err)?;
        let skip_null = usize::from(dictionary.validity.is_some() && !indices.contains(&0));
        let values = dictionary_values(py, dictionary, ctx, materializer, type_name, skip_null)?;
        for (row, &index) in indices.iter().enumerate() {
            let index = usize::try_from(index)
                .ok()
                .and_then(|index| index.checked_sub(skip_null))
                .ok_or_else(lc_index_err)?;
            let item = values.get(index).ok_or_else(lc_index_err)?;
            sink(row, item.clone_ref(py).into_ptr());
        }
        return Ok(());
    }
    if let Some((kind, bytes)) = crate::buffers::copy_primitive_values(py, col, rows)? {
        let payload = (kind, bytes, rows).into_pyobject(py)?;
        // Safety: payload is alive and the caller's sink owns each transferred reference.
        return apply_materializer(
            py,
            materializer,
            type_name,
            payload.as_any(),
            rows,
            "native_buffer",
            sink,
        );
    }
    let values = PyList::new(py, native_values(py, col, ctx, rows)?)?;
    // Safety: values is alive and the caller's sink owns each transferred reference.
    apply_materializer(
        py,
        materializer,
        type_name,
        values.as_any(),
        rows,
        "native",
        sink,
    )
}

/// Assemble arrays after all child callbacks have finished.
///
/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
pub(super) unsafe fn fill_array<'py, S>(
    py: Python<'py>,
    col: &ArrayColumn,
    ctx: &ColumnCtx<'py>,
    rows: usize,
    sink: &mut S,
) -> PyResult<()>
where
    S: FnMut(usize, *mut ffi::PyObject),
{
    let element_ctx = ctx.element.as_deref().ok_or_else(|| ctx_missing("Array"))?;
    let offsets = col.offsets.get(..=rows).ok_or_else(array_bounds_err)?;
    if offsets[0] != 0 {
        return Err(array_bounds_err());
    }
    let mut previous = 0;
    for &offset in offsets {
        if offset < previous || usize::try_from(offset).map_or(true, |end| end > col.values.len()) {
            return Err(array_bounds_err());
        }
        previous = offset;
    }
    let total = usize::try_from(offsets[rows]).map_err(|_| array_bounds_err())?;
    // Safety: offsets were checked against the owned child column.
    let mut values = materialize_run(py, &col.values, element_ctx, total)?.into_iter();
    for (row, pair) in offsets.windows(2).enumerate() {
        let len = (pair[1] - pair[0]) as usize;
        // Safety: the new list is owned here until all slots have been initialized.
        let list = Bound::from_owned_ptr_or_err(py, ffi::PyList_New(len as ffi::Py_ssize_t))?;
        for slot in 0..len {
            let item = values.next().ok_or_else(array_bounds_err)?;
            ffi::PyList_SET_ITEM(list.as_ptr(), slot as ffi::Py_ssize_t, item.into_ptr());
        }
        sink(row, list.into_ptr());
    }
    Ok(())
}

/// Build complete tuples before exposing them to Python callbacks.
/// Unlike containers::fill_tuple, this path must not expose uninitialized slots.
///
/// # Safety
///
/// The attached Python token and `fill_column` sink contract must hold.
pub(super) unsafe fn fill_tuple<'py, S>(
    py: Python<'py>,
    col: &TupleColumn,
    ctx: &ColumnCtx<'py>,
    rows: usize,
    sink: &mut S,
) -> PyResult<()>
where
    S: FnMut(usize, *mut ffi::PyObject),
{
    let contexts = ctx.fields.as_deref().ok_or_else(|| ctx_missing("Tuple"))?;
    if contexts.len() != col.fields.len() {
        return Err(ctx_count_mismatch("Tuple"));
    }
    if col.fields.iter().any(|field| field.len() < rows) {
        return Err(tuple_shape_err());
    }
    let mut fields = col
        .fields
        .iter()
        .zip(contexts)
        // Safety: every field has at least rows cells and retains its completed results.
        .map(|(field, context)| Ok(materialize_run(py, field, context, rows)?.into_iter()))
        .collect::<PyResult<Vec<_>>>()?;
    for row in 0..rows {
        if col
            .validity
            .as_ref()
            .is_some_and(|validity| !validity.is_valid(row))
        {
            for field in &mut fields {
                field.next().ok_or_else(tuple_shape_err)?;
            }
            // Safety: the sink takes over this owned None reference.
            sink(row, none_owned_ptr());
        } else if let Some(names) = &ctx.tuple_names {
            let value = PyDict::new(py);
            for (name, field) in names.iter().zip(&mut fields) {
                value.set_item(name, field.next().ok_or_else(tuple_shape_err)?)?;
            }
            sink(row, value.into_ptr());
        } else {
            // Safety: this fresh tuple stays private until every slot is initialized.
            let value = Bound::from_owned_ptr_or_err(
                py,
                ffi::PyTuple_New(fields.len() as ffi::Py_ssize_t),
            )?;
            for (slot, field) in fields.iter_mut().enumerate() {
                let item = field.next().ok_or_else(tuple_shape_err)?;
                ffi::PyTuple_SET_ITEM(value.as_ptr(), slot as ffi::Py_ssize_t, item.into_ptr());
            }
            sink(row, value.into_ptr());
        }
    }
    Ok(())
}
