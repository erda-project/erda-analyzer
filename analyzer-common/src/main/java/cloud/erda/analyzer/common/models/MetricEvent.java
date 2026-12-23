// Copyright (c) 2021 Terminus, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cloud.erda.analyzer.common.models;

import cloud.erda.analyzer.common.utils.StringBuilderUtils;
import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

/**
 * POJO-friendly MetricEvent. The fields/tags are stored in parallel arrays so that
 * Flink's PojoSerializer can handle them directly (instead of falling back to Kryo,
 * which used to dominate the CPU in the window operator).
 */
@Getter
@Setter
public class MetricEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final byte FIELD_TYPE_LONG = 0;
    private static final byte FIELD_TYPE_DOUBLE = 1;
    private static final byte FIELD_TYPE_STRING = 2;

    // measurement name
    private String name;

    // timestamp for metric
    private long timestamp;

    // tags
    @JsonIgnore
    private String[] tagKeys = new String[0];
    @JsonIgnore
    private String[] tagValues = new String[0];

    // fields
    @JsonIgnore
    private String[] fieldKeys = new String[0];
    @JsonIgnore
    private byte[] fieldTypes = new byte[0];
    @JsonIgnore
    private long[] fieldLongs = new long[0];
    @JsonIgnore
    private double[] fieldDoubles = new double[0];
    @JsonIgnore
    private String[] fieldStrings = new String[0];

    // copy a metric (same shallow semantics as before: shared tag/field storage)
    public MetricEvent copy() {
        MetricEvent metric = new MetricEvent();
        metric.name = this.name;
        metric.timestamp = this.timestamp;
        metric.tagKeys = this.tagKeys;
        metric.tagValues = this.tagValues;
        metric.fieldKeys = this.fieldKeys;
        metric.fieldTypes = this.fieldTypes;
        metric.fieldLongs = this.fieldLongs;
        metric.fieldDoubles = this.fieldDoubles;
        metric.fieldStrings = this.fieldStrings;
        return metric;
    }

    // add tag with ignored empty key and val
    public MetricEvent addTag(String key, String val) {
        if (key == null || "".equals(key)) return this;
        if (val == null || "".equals(val)) return this;
        putTag(key, val);
        return this;
    }

    public MetricEvent addField(String key, Object val) {
        if (key == null || "".equals(key)) return this;
        if (val == null) return this;
        putField(key, val);
        return this;
    }

    public Map<String, String> getTags() {
        return new TagMap(this);
    }

    public void setTags(Map<String, String> tags) {
        this.tagKeys = new String[0];
        this.tagValues = new String[0];
        if (tags != null) {
            for (Map.Entry<String, String> entry : tags.entrySet()) {
                putTag(entry.getKey(), entry.getValue());
            }
        }
    }

    public Map<String, Object> getFields() {
        return new FieldMap(this);
    }

    public void setFields(Map<String, Object> fields) {
        this.fieldKeys = new String[0];
        this.fieldTypes = new byte[0];
        this.fieldLongs = new long[0];
        this.fieldDoubles = new double[0];
        this.fieldStrings = new String[0];
        if (fields != null) {
            for (Map.Entry<String, Object> entry : fields.entrySet()) {
                putField(entry.getKey(), entry.getValue());
            }
        }
    }

    private int tagIndexOf(Object key) {
        for (int i = 0; i < tagKeys.length; i++) {
            if (Objects.equals(tagKeys[i], key)) {
                return i;
            }
        }
        return -1;
    }

    private String putTag(String key, String value) {
        int index = tagIndexOf(key);
        if (index >= 0) {
            String old = tagValues[index];
            tagValues[index] = value;
            return old;
        }
        int length = tagKeys.length;
        tagKeys = Arrays.copyOf(tagKeys, length + 1);
        tagValues = Arrays.copyOf(tagValues, length + 1);
        tagKeys[length] = key;
        tagValues[length] = value;
        return null;
    }

    private String removeTag(Object key) {
        int index = tagIndexOf(key);
        if (index < 0) {
            return null;
        }
        String old = tagValues[index];
        int length = tagKeys.length;
        String[] newKeys = new String[length - 1];
        String[] newValues = new String[length - 1];
        System.arraycopy(tagKeys, 0, newKeys, 0, index);
        System.arraycopy(tagKeys, index + 1, newKeys, index, length - index - 1);
        System.arraycopy(tagValues, 0, newValues, 0, index);
        System.arraycopy(tagValues, index + 1, newValues, index, length - index - 1);
        tagKeys = newKeys;
        tagValues = newValues;
        return old;
    }

    private void clearTags() {
        tagKeys = new String[0];
        tagValues = new String[0];
    }

    private int fieldIndexOf(Object key) {
        for (int i = 0; i < fieldKeys.length; i++) {
            if (Objects.equals(fieldKeys[i], key)) {
                return i;
            }
        }
        return -1;
    }

    private Object fieldValueAt(int index) {
        switch (fieldTypes[index]) {
            case FIELD_TYPE_LONG:
                return fieldLongs[index];
            case FIELD_TYPE_DOUBLE:
                return fieldDoubles[index];
            default:
                return fieldStrings[index];
        }
    }

    private Object putField(String key, Object value) {
        byte type;
        if (value instanceof Double || value instanceof Float) {
            type = FIELD_TYPE_DOUBLE;
        } else if (value instanceof Number) {
            type = FIELD_TYPE_LONG;
        } else {
            type = FIELD_TYPE_STRING;
        }

        int index = fieldIndexOf(key);
        Object old = null;
        if (index >= 0) {
            old = fieldValueAt(index);
        } else {
            int length = fieldKeys.length;
            fieldKeys = Arrays.copyOf(fieldKeys, length + 1);
            fieldTypes = Arrays.copyOf(fieldTypes, length + 1);
            fieldLongs = Arrays.copyOf(fieldLongs, length + 1);
            fieldDoubles = Arrays.copyOf(fieldDoubles, length + 1);
            fieldStrings = Arrays.copyOf(fieldStrings, length + 1);
            fieldKeys[length] = key;
            index = length;
        }

        fieldTypes[index] = type;
        switch (type) {
            case FIELD_TYPE_LONG:
                fieldLongs[index] = ((Number) value).longValue();
                fieldDoubles[index] = 0d;
                fieldStrings[index] = null;
                break;
            case FIELD_TYPE_DOUBLE:
                fieldDoubles[index] = ((Number) value).doubleValue();
                fieldLongs[index] = 0L;
                fieldStrings[index] = null;
                break;
            default:
                fieldStrings[index] = String.valueOf(value);
                fieldLongs[index] = 0L;
                fieldDoubles[index] = 0d;
                break;
        }
        return old;
    }

    private Object removeField(Object key) {
        int index = fieldIndexOf(key);
        if (index < 0) {
            return null;
        }
        Object old = fieldValueAt(index);
        fieldKeys = removeAt(fieldKeys, index);
        fieldTypes = removeAt(fieldTypes, index);
        fieldLongs = removeAt(fieldLongs, index);
        fieldDoubles = removeAt(fieldDoubles, index);
        fieldStrings = removeAt(fieldStrings, index);
        return old;
    }

    private void clearFields() {
        fieldKeys = new String[0];
        fieldTypes = new byte[0];
        fieldLongs = new long[0];
        fieldDoubles = new double[0];
        fieldStrings = new String[0];
    }

    private static String[] removeAt(String[] source, int index) {
        String[] result = new String[source.length - 1];
        System.arraycopy(source, 0, result, 0, index);
        System.arraycopy(source, index + 1, result, index, source.length - index - 1);
        return result;
    }

    private static byte[] removeAt(byte[] source, int index) {
        byte[] result = new byte[source.length - 1];
        System.arraycopy(source, 0, result, 0, index);
        System.arraycopy(source, index + 1, result, index, source.length - index - 1);
        return result;
    }

    private static long[] removeAt(long[] source, int index) {
        long[] result = new long[source.length - 1];
        System.arraycopy(source, 0, result, 0, index);
        System.arraycopy(source, index + 1, result, index, source.length - index - 1);
        return result;
    }

    private static double[] removeAt(double[] source, int index) {
        double[] result = new double[source.length - 1];
        System.arraycopy(source, 0, result, 0, index);
        System.arraycopy(source, index + 1, result, index, source.length - index - 1);
        return result;
    }

    @Override
    public String toString() {
        StringBuilder sb = StringBuilderUtils.getCachedStringBuilder();
        sb.append(timestamp).append(" [Name=").append(name).append("] Tags[");
        for (int i = 0; i < tagKeys.length; i++) {
            sb.append(tagKeys[i]).append("=").append(tagValues[i]).append(" ");
        }
        sb.append("] Fields[");
        for (int i = 0; i < fieldKeys.length; i++) {
            sb.append(fieldKeys[i]).append("=").append(fieldValueAt(i).toString()).append(" ");
        }
        sb.append("]");
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MetricEvent)) {
            return false;
        }
        MetricEvent that = (MetricEvent) o;
        return timestamp == that.timestamp
                && Objects.equals(name, that.name)
                && Objects.equals(getTags(), that.getTags())
                && Objects.equals(getFields(), that.getFields());
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, timestamp, getTags(), getFields());
    }

    private static final class TagMap extends AbstractMap<String, String> {

        private final MetricEvent event;

        private TagMap(MetricEvent event) {
            this.event = event;
        }

        @Override
        public int size() {
            return event.tagKeys.length;
        }

        @Override
        public boolean containsKey(Object key) {
            return event.tagIndexOf(key) >= 0;
        }

        @Override
        public String get(Object key) {
            int index = event.tagIndexOf(key);
            return index < 0 ? null : event.tagValues[index];
        }

        @Override
        public String put(String key, String value) {
            return event.putTag(key, value);
        }

        @Override
        public String remove(Object key) {
            return event.removeTag(key);
        }

        @Override
        public void clear() {
            event.clearTags();
        }

        @Override
        public Set<Entry<String, String>> entrySet() {
            return new AbstractSet<Entry<String, String>>() {
                @Override
                public Iterator<Entry<String, String>> iterator() {
                    return new Iterator<Entry<String, String>>() {
                        private int index = 0;

                        @Override
                        public boolean hasNext() {
                            return index < event.tagKeys.length;
                        }

                        @Override
                        public Entry<String, String> next() {
                            if (index >= event.tagKeys.length) {
                                throw new NoSuchElementException();
                            }
                            final int current = index++;
                            return new Entry<String, String>() {
                                @Override
                                public String getKey() {
                                    return event.tagKeys[current];
                                }

                                @Override
                                public String getValue() {
                                    return event.tagValues[current];
                                }

                                @Override
                                public String setValue(String value) {
                                    String old = event.tagValues[current];
                                    event.tagValues[current] = value;
                                    return old;
                                }
                            };
                        }

                        @Override
                        public void remove() {
                            throw new UnsupportedOperationException();
                        }
                    };
                }

                @Override
                public int size() {
                    return event.tagKeys.length;
                }
            };
        }
    }

    private static final class FieldMap extends AbstractMap<String, Object> {

        private final MetricEvent event;

        private FieldMap(MetricEvent event) {
            this.event = event;
        }

        @Override
        public int size() {
            return event.fieldKeys.length;
        }

        @Override
        public boolean containsKey(Object key) {
            return event.fieldIndexOf(key) >= 0;
        }

        @Override
        public Object get(Object key) {
            int index = event.fieldIndexOf(key);
            return index < 0 ? null : event.fieldValueAt(index);
        }

        @Override
        public Object put(String key, Object value) {
            return event.putField(key, value);
        }

        @Override
        public Object remove(Object key) {
            return event.removeField(key);
        }

        @Override
        public void clear() {
            event.clearFields();
        }

        @Override
        public Set<Entry<String, Object>> entrySet() {
            return new AbstractSet<Entry<String, Object>>() {
                @Override
                public Iterator<Entry<String, Object>> iterator() {
                    return new Iterator<Entry<String, Object>>() {
                        private int index = 0;

                        @Override
                        public boolean hasNext() {
                            return index < event.fieldKeys.length;
                        }

                        @Override
                        public Entry<String, Object> next() {
                            if (index >= event.fieldKeys.length) {
                                throw new NoSuchElementException();
                            }
                            final int current = index++;
                            return new Entry<String, Object>() {
                                @Override
                                public String getKey() {
                                    return event.fieldKeys[current];
                                }

                                @Override
                                public Object getValue() {
                                    return event.fieldValueAt(current);
                                }

                                @Override
                                public Object setValue(Object value) {
                                    Object old = event.fieldValueAt(current);
                                    event.putField(event.fieldKeys[current], value);
                                    return old;
                                }
                            };
                        }

                        @Override
                        public void remove() {
                            throw new UnsupportedOperationException();
                        }
                    };
                }

                @Override
                public int size() {
                    return event.fieldKeys.length;
                }
            };
        }
    }
}
