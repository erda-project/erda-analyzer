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

package cloud.erda.analyzer.runtime.expression.filters;

import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

public final class FilterPatternCache {

    private static final ConcurrentHashMap<String, Pattern> CACHE = new ConcurrentHashMap<>();

    private FilterPatternCache() {
    }

    public static Pattern get(String rawPattern) {
        Pattern pattern = CACHE.get(rawPattern);
        if (pattern != null) {
            return pattern;
        }
        pattern = Pattern.compile(rawPattern.replace("*", ".*").replace("?", ".?"));
        Pattern existing = CACHE.putIfAbsent(rawPattern, pattern);
        return existing != null ? existing : pattern;
    }
}
