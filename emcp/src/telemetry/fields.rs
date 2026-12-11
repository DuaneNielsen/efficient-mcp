//! Apply the application's field declaration before logging or exporting any values.
use std::any::TypeId;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Value, ValueSet, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

pub(super) type Declaration = Arc<OnceLock<Vec<&'static str>>>;

pub(super) struct ApplicationFields<L> {
    pub inner: L,
    pub declaration: Declaration,
}

struct Selected<'a> {
    allowed: &'a [&'static str],
    values: Vec<Option<Box<dyn Value>>>,
}

impl Selected<'_> {
    fn keep(&self, field: &Field) -> bool {
        field.name() == "message" || self.allowed.contains(&field.name())
    }
}

macro_rules! copy_field {
    ($method:ident, $ty:ty) => {
        fn $method(&mut self, field: &Field, value: $ty) {
            if self.keep(field) {
                self.values[field.index()] = Some(Box::new(value.to_owned()));
            }
        }
    };
}

impl Visit for Selected<'_> {
    copy_field!(record_bool, bool);
    copy_field!(record_f64, f64);
    copy_field!(record_i64, i64);
    copy_field!(record_u64, u64);
    copy_field!(record_i128, i128);
    copy_field!(record_u128, u128);
    copy_field!(record_str, &str);

    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        if self.keep(field) {
            self.values[field.index()] = Some(Box::new(Box::<[u8]>::from(value)));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if self.keep(field) {
            self.values[field.index()] = Some(Box::new(format!("{value:?}")));
        }
    }
}

impl<L> ApplicationFields<L> {
    fn needs_filter(&self, meta: &Metadata<'_>) -> bool {
        // Use the originating Rust module so application-selected tracing targets
        // can still be used to configure log levels.
        let framework = meta
            .module_path()
            .is_some_and(|path| path == "emcp" || path.starts_with("emcp::"));
        let allowed = self
            .declaration
            .get()
            .map(Vec::as_slice)
            .unwrap_or_default();
        !framework
            && meta
                .fields()
                .iter()
                .any(|f| f.name() != "message" && !allowed.contains(&f.name()))
    }

    fn select(
        &self,
        meta: &Metadata<'_>,
        record: impl FnOnce(&mut Selected<'_>),
        emit: impl FnOnce(&ValueSet<'_>),
    ) {
        let mut selected = Selected {
            allowed: self
                .declaration
                .get()
                .map(Vec::as_slice)
                .unwrap_or_default(),
            values: (0..meta.fields().len()).map(|_| None).collect(),
        };
        record(&mut selected);
        let values: Vec<_> = selected.values.iter().map(Option::as_deref).collect();
        emit(&meta.fields().value_set_all(&values));
    }
}

// Both the formatter and the OpenTelemetry layer see the same projection,
// including late recordings. They continue to manage span IDs and ancestry.
impl<S, L> Layer<S> for ApplicationFields<L>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    L: Layer<S>,
{
    fn on_layer(&mut self, subscriber: &mut S) {
        self.inner.on_layer(subscriber);
    }
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let meta = attrs.metadata();
        if !self.needs_filter(meta) {
            return self.inner.on_new_span(attrs, id, ctx);
        }
        self.select(
            meta,
            |v| attrs.record(v),
            |values| {
                let selected = if let Some(parent) = attrs.parent() {
                    Attributes::child_of(parent.clone(), meta, values)
                } else if attrs.is_root() {
                    Attributes::new_root(meta, values)
                } else {
                    Attributes::new(meta, values)
                };
                self.inner.on_new_span(&selected, id, ctx);
            },
        );
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, ctx: Context<'_, S>) {
        let Some(meta) = ctx.metadata(id) else { return };
        if !self.needs_filter(meta) {
            return self.inner.on_record(id, record, ctx);
        }
        self.select(
            meta,
            |v| record.record(v),
            |values| self.inner.on_record(id, &Record::new(values), ctx),
        );
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let meta = event.metadata();
        if !self.needs_filter(meta) {
            return self.inner.on_event(event, ctx);
        }
        self.select(
            meta,
            |v| event.record(v),
            |values| {
                let selected = if event.is_contextual() {
                    Event::new(meta, values)
                } else {
                    Event::new_child_of(event.parent().cloned(), meta, values)
                };
                self.inner.on_event(&selected, ctx);
            },
        );
    }

    fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, S>) {
        self.inner.on_follows_from(id, follows, ctx);
    }
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.inner.on_enter(id, ctx);
    }
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.inner.on_exit(id, ctx);
    }
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.inner.on_close(id, ctx);
    }
    fn on_id_change(&self, old: &Id, new: &Id, ctx: Context<'_, S>) {
        self.inner.on_id_change(old, new, ctx);
    }

    unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
        // SAFETY: inner lives as long as self and answers for this exact type ID.
        // OpenTelemetrySpanExt uses this hook to look up its parent-context layer.
        unsafe { self.inner.downcast_raw(id) }
    }
}
