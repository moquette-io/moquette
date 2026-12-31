package io.moquette.broker.config;

import java.util.Map;

/**
 * Container of raw settings, which are genrally key, value maps.
 * */
public class Settings {
    private final IConfig config;
    private final Map<String, String> map;

    public static Settings from(IConfig config) {
        return new Settings(config, null);
    }

    public static Settings from(Map<String, String> config) {
        return new Settings(null, config);
    }

    private Settings(IConfig config, Map<String, String> map) {
        this.config = config;
        this.map = map;
    }

    public String get(String key) {
        if (map != null && map.containsKey(key)) {
            return map.get(key);
        }
        return config.getProperty(key);
    }
}
