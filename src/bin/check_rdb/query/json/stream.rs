use versal::foundation::io::store::structure::stream::groups::{StreamConsumer, StreamGroup};
use versal::foundation::io::store::structure::stream::{StreamID, ValkeyStream};

use super::writer::Writer;

impl Writer<'_> {
    pub(super) fn stream(&mut self, stream: &ValkeyStream) -> Result<(), String> {
        self.raw("{\"entries\":[")?;
        for (index, (id, fields)) in stream.iter().enumerate() {
            self.separator(index)?;
            self.raw("{\"id\":")?;
            self.stream_id(id)?;
            self.raw(",\"fields\":[")?;
            for (index, (field, value)) in fields.iter().enumerate() {
                self.separator(index)?;
                self.raw("[")?;
                self.leaf(field)?;
                self.raw(",")?;
                self.leaf(value)?;
                self.raw("]")?;
            }
            self.raw("]}")?;
        }
        self.raw("],\"last_id\":")?;
        self.stream_id(&stream.last_id)?;
        self.raw(",\"entries_added\":")?;
        self.number(stream.entries_added)?;
        self.raw(",\"max_deleted_entry_id\":")?;
        self.stream_id(&stream.max_deleted_entry_id)?;
        self.raw(",\"recorded_first_entry_id\":")?;
        self.stream_id(&stream.recorded_first_entry_id())?;
        self.raw(",\"groups\":[")?;
        for (index, group) in stream.groups().enumerate() {
            self.separator(index)?;
            self.stream_group(group)?;
        }
        self.raw("]}")
    }

    fn stream_id(&mut self, id: &StreamID) -> Result<(), String> {
        self.raw("\"")?;
        self.number(id)?;
        self.raw("\"")
    }

    fn stream_group(&mut self, group: &StreamGroup) -> Result<(), String> {
        self.raw("{\"name\":")?;
        self.leaf(&group.name)?;
        self.raw(",\"last_id\":")?;
        self.stream_id(&group.last_id)?;
        self.raw(",\"entries_read\":")?;
        match group.entries_read {
            Some(read) => self.number(read)?,
            None => self.raw("null")?,
        }
        self.raw(",\"consumers\":[")?;
        for (index, consumer) in group.consumers.values().enumerate() {
            self.separator(index)?;
            self.stream_consumer(consumer)?;
        }
        self.raw("],\"pending\":[")?;
        for (index, (id, pending)) in group.pending.iter().enumerate() {
            self.separator(index)?;
            self.raw("{\"id\":")?;
            self.stream_id(id)?;
            self.raw(",\"consumer\":")?;
            self.leaf(&pending.consumer)?;
            self.raw(",\"delivery_time_ms\":")?;
            self.number(pending.delivery_time_ms)?;
            self.raw(",\"delivery_count\":")?;
            self.number(pending.delivery_count)?;
            self.raw("}")?;
        }
        self.raw("]}")
    }

    fn stream_consumer(&mut self, consumer: &StreamConsumer) -> Result<(), String> {
        self.raw("{\"name\":")?;
        self.leaf(&consumer.name)?;
        self.raw(",\"seen_time_ms\":")?;
        self.number(consumer.seen_time_ms)?;
        self.raw(",\"active_time_ms\":")?;
        match consumer.active_time_ms {
            Some(time_ms) => self.number(time_ms)?,
            None => self.raw("null")?,
        }
        self.raw(",\"pending\":[")?;
        for (index, id) in consumer.pending.iter().enumerate() {
            self.separator(index)?;
            self.stream_id(id)?;
        }
        self.raw("]}")
    }
}
