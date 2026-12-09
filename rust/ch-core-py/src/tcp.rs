use std::error::Error;

use ch_core_rs::native::decode::decode_next_block;
use ch_core_rs::native::varint::ByteReader;
use ch_tcp_proto::{
    ClientHello, Connection, Event, FailureKind, InsertBlockError, ProtocolError, Query,
    ServerHello, SettingKind, State, DEFAULT_MAX_BLOCK_BYTES,
};
use pyo3::exceptions::{PyEOFError, PyMemoryError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};

use crate::decoder::{decode_err, decode_err_ref, decode_options};
use crate::pyval::bytes_owned_ptr;

#[pyclass]
pub struct TcpConnection {
    inner: Connection,
    os_user: String,
    client_hostname: String,
    server_hello: Option<Box<ServerHello>>,
    poisoned: bool,
}

fn py_bytes<'py>(py: Python<'py>, bytes: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    // SAFETY: bytes_owned_ptr returns an owned Python bytes reference on success.
    unsafe {
        let ptr = bytes_owned_ptr(py, bytes)?;
        Ok(Bound::from_owned_ptr(py, ptr).cast_into_unchecked())
    }
}

fn protocol_error_message(error: &ProtocolError) -> String {
    match error.source() {
        Some(source) => format!("{error}: {source}"),
        None => error.to_string(),
    }
}

fn command_err(error: ProtocolError) -> PyErr {
    match error {
        ProtocolError::InvalidInsertBlock(InsertBlockError::Decode(error)) => {
            decode_err_ref(&error)
        }
        ProtocolError::InvalidState { .. }
        | ProtocolError::StringTooLong { .. }
        | ProtocolError::EmptyName { .. }
        | ProtocolError::DuplicateName { .. }
        | ProtocolError::QueryOutputTooLarge { .. }
        | ProtocolError::UnsupportedQueryRevision { .. }
        | ProtocolError::BinaryNativeTypeEncodingUnsupported
        | ProtocolError::InvalidInsertBlock(
            InsertBlockError::Truncated
            | InsertBlockError::TrailingBytes { .. }
            | InsertBlockError::NoColumns
            | InsertBlockError::TooLarge { .. },
        ) => PyValueError::new_err(protocol_error_message(&error)),
        ProtocolError::InsertOutputAllocationFailed { .. } => {
            PyMemoryError::new_err(protocol_error_message(&error))
        }
        _ => PyRuntimeError::new_err(protocol_error_message(&error)),
    }
}

fn hello_dict<'py>(py: Python<'py>, hello: &ServerHello) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    result.set_item("server_name", &hello.server_name)?;
    result.set_item("version_major", hello.version_major)?;
    result.set_item("version_minor", hello.version_minor)?;
    result.set_item("revision", hello.revision)?;
    result.set_item("effective_revision", hello.effective_revision)?;
    result.set_item("timezone", &hello.timezone)?;
    result.set_item("display_name", &hello.display_name)?;
    result.set_item("version_patch", hello.version_patch)?;
    Ok(result)
}

fn query_pairs(input: Option<&Bound<'_, PyList>>) -> PyResult<Vec<(String, String)>> {
    input.map_or_else(|| Ok(Vec::new()), |items| items.extract())
}

impl TcpConnection {
    fn query_input(
        &self,
        sql: String,
        query_id: &str,
        settings: Option<&Bound<'_, PyList>>,
        parameters: Option<&Bound<'_, PyList>>,
    ) -> PyResult<Query> {
        let mut query = Query::new(sql)
            .with_query_id(query_id)
            .with_os_user(self.os_user.as_str())
            .with_hostname(self.client_hostname.as_str());
        if let Some(settings) = settings {
            for entry in settings.try_iter()? {
                let entry = entry?;
                let (name, value, kind) = match entry.cast::<PyTuple>()?.len() {
                    2 => {
                        let (name, value) = entry.extract::<(String, String)>()?;
                        (name, value, SettingKind::Important)
                    }
                    3 => {
                        let (name, value, kind) = entry.extract::<(String, String, &str)>()?;
                        let kind = match kind {
                            "important" => SettingKind::Important,
                            "optional" => SettingKind::Optional,
                            "custom" => SettingKind::Custom,
                            _ => {
                                return Err(PyValueError::new_err(format!(
                                    "Unknown TCP setting kind {kind:?}"
                                )))
                            }
                        };
                        (name, value, kind)
                    }
                    length => {
                        return Err(PyValueError::new_err(format!(
                            "TCP setting tuples must have 2 or 3 items, got {length}"
                        )))
                    }
                };
                query = query.with_setting_kind(name, value, kind);
            }
        }
        for (name, value) in query_pairs(parameters)? {
            query = query.with_parameter(name, value);
        }
        Ok(query)
    }

    fn check_poisoned(&self) -> PyResult<()> {
        if self.poisoned {
            return Err(PyRuntimeError::new_err("TCP connection is poisoned"));
        }
        Ok(())
    }

    fn events<'py>(
        &mut self,
        py: Python<'py>,
        error: Option<ProtocolError>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let output = PyList::empty(py);
        let mut conversion_error = None;
        macro_rules! emit {
            ($kind:literal, $payload:expr) => {
                output.append((pyo3::intern!(py, $kind), $payload))?
            };
        }
        while let Some(event) = self.inner.poll_event() {
            match event {
                Event::ServerHello(hello) => {
                    let value = hello_dict(py, &hello)?;
                    self.server_hello = Some(hello);
                    emit!("ServerHello", value);
                }
                Event::Data(block) => emit!("Data", py_bytes(py, &block)?),
                Event::Totals(block) => emit!("Totals", py_bytes(py, &block)?),
                Event::Extremes(block) => emit!("Extremes", py_bytes(py, &block)?),
                Event::InsertSchema(block) => {
                    let schema = self
                        .inner
                        .effective_revision()
                        .ok_or_else(|| PyRuntimeError::new_err("Missing TCP revision"))
                        .and_then(|revision| {
                            let options = decode_options(false, Some(revision));
                            decode_next_block(&mut ByteReader::new(&block), &options)
                                .map_err(decode_err)?
                                .ok_or_else(|| {
                                    PyRuntimeError::new_err("Missing INSERT schema block")
                                })
                        });
                    let fields = match schema {
                        Ok(batch) => {
                            let fields = PyList::empty(py);
                            for field in batch.schema.fields {
                                fields.append((field.name, field.ch_type.to_string()))?;
                            }
                            Some(fields)
                        }
                        Err(error) => {
                            conversion_error.get_or_insert(error);
                            None
                        }
                    };
                    emit!("InsertSchema", (py_bytes(py, &block)?, fields));
                }
                Event::Progress(value) => emit!(
                    "Progress",
                    (
                        value.read_rows,
                        value.read_bytes,
                        value.total_rows_to_read,
                        value.written_rows,
                        value.written_bytes,
                        value.elapsed_ns,
                    )
                ),
                Event::ProfileInfo(value) => emit!(
                    "ProfileInfo",
                    (
                        value.rows,
                        value.blocks,
                        value.bytes,
                        value.applied_limit,
                        value.rows_before_limit,
                        value.unused_obsolete_field,
                    )
                ),
                Event::Exception(value) => emit!(
                    "Exception",
                    (
                        value.code,
                        value.name,
                        value.message,
                        value.stack_trace,
                        value.has_nested,
                        value.truncated,
                    )
                ),
                Event::Pong => emit!("Pong", py.None()),
                Event::EndOfStream => emit!("EndOfStream", py.None()),
                Event::Log(_) | Event::ProfileEvents(_) | Event::TableColumns { .. } => {}
                _ => {
                    conversion_error
                        .get_or_insert_with(|| PyRuntimeError::new_err("Unsupported TCP event"));
                }
            }
        }
        let error = error
            .map(|error| match error {
                ProtocolError::InvalidState { .. } => PyValueError::new_err(error.to_string()),
                ProtocolError::UnexpectedEof => PyEOFError::new_err(error.to_string()),
                ProtocolError::Decode(error) => decode_err_ref(&error),
                _ => PyRuntimeError::new_err(protocol_error_message(&error)),
            })
            .or(conversion_error);
        if let Some(error) = &error {
            error.set_context(py, None);
        }
        (output, error).into_pyobject(py)
    }
}

#[pymethods]
impl TcpConnection {
    #[new]
    #[pyo3(signature = (
        client_name, user, password="", database="", quota_key="", compression=false,
        max_block_bytes=DEFAULT_MAX_BLOCK_BYTES, *,
        client_version_major=0, client_version_minor=0, os_user="", client_hostname=""
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        client_name: &str,
        user: &str,
        password: &str,
        database: &str,
        quota_key: &str,
        compression: bool,
        max_block_bytes: usize,
        client_version_major: u64,
        client_version_minor: u64,
        os_user: &str,
        client_hostname: &str,
    ) -> PyResult<Self> {
        let hello = ClientHello::new(client_name, user)
            .with_client_version(client_version_major, client_version_minor)
            .with_password(password)
            .with_database(database)
            .with_quota_key(quota_key);
        let inner = Connection::new(hello)
            .map_err(command_err)?
            .with_compression(compression)
            .with_max_block_bytes(max_block_bytes);
        Ok(Self {
            inner,
            os_user: os_user.to_owned(),
            client_hostname: client_hostname.to_owned(),
            server_hello: None,
            poisoned: false,
        })
    }

    fn take_output<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        self.check_poisoned()?;
        self.poisoned = true;
        let output = py_bytes(py, &self.inner.take_output())?;
        self.poisoned = false;
        Ok(output)
    }

    fn feed<'py>(&mut self, py: Python<'py>, data: Py<PyBytes>) -> PyResult<Bound<'py, PyTuple>> {
        self.check_poisoned()?;
        self.poisoned = true;
        let bytes = data.as_bytes(py);
        let error = py.detach(|| self.inner.feed(bytes)).err();
        let output = self.events(py, error)?;
        self.poisoned = false;
        Ok(output)
    }

    fn finish<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        self.check_poisoned()?;
        self.poisoned = true;
        let error = self.inner.finish().err();
        let output = self.events(py, error)?;
        self.poisoned = false;
        Ok(output)
    }

    #[pyo3(signature = (sql, query_id="", settings=None, parameters=None))]
    fn query(
        &mut self,
        py: Python<'_>,
        sql: String,
        query_id: &str,
        settings: Option<&Bound<'_, PyList>>,
        parameters: Option<&Bound<'_, PyList>>,
    ) -> PyResult<()> {
        self.check_poisoned()?;
        let query = self.query_input(sql, query_id, settings, parameters)?;
        py.detach(|| self.inner.query(query)).map_err(command_err)
    }

    #[pyo3(signature = (sql, query_id="", settings=None, parameters=None))]
    fn insert(
        &mut self,
        py: Python<'_>,
        sql: String,
        query_id: &str,
        settings: Option<&Bound<'_, PyList>>,
        parameters: Option<&Bound<'_, PyList>>,
    ) -> PyResult<()> {
        self.check_poisoned()?;
        let query = self.query_input(sql, query_id, settings, parameters)?;
        py.detach(|| self.inner.insert(query)).map_err(command_err)
    }

    fn insert_data(&mut self, py: Python<'_>, block: Py<PyBytes>) -> PyResult<()> {
        self.check_poisoned()?;
        let bytes = block.as_bytes(py);
        py.detach(|| self.inner.insert_data(bytes))
            .map_err(command_err)
    }

    fn finish_insert(&mut self) -> PyResult<()> {
        self.check_poisoned()?;
        self.inner.finish_insert().map_err(command_err)
    }

    fn ping(&mut self) -> PyResult<()> {
        self.check_poisoned()?;
        self.inner.ping().map_err(command_err)
    }

    #[getter]
    fn reusable(&self) -> bool {
        !self.poisoned && self.inner.state() == State::Ready
    }

    #[getter]
    fn state(&self) -> &'static str {
        match self.inner.state() {
            State::Handshaking => "Handshaking",
            State::Ready => "Ready",
            State::Querying => "Querying",
            State::AwaitingInsertSchema => "AwaitingInsertSchema",
            State::Inserting => "Inserting",
            State::FinishingInsert => "FinishingInsert",
            State::AwaitingPong => "AwaitingPong",
            State::Failed(FailureKind::ServerException) => "Failed(ServerException)",
            State::Failed(FailureKind::Protocol) => "Failed(Protocol)",
            State::Failed(FailureKind::InsertEndedBeforeSchema) => {
                "Failed(InsertEndedBeforeSchema)"
            }
            State::Closed => "Closed",
            _ => "Unknown",
        }
    }

    #[getter]
    fn revision(&self) -> Option<u64> {
        self.inner.effective_revision()
    }

    #[getter]
    fn server_hello<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        self.server_hello
            .as_ref()
            .map(|hello| hello_dict(py, hello))
            .transpose()
    }
}
