package io.moquette.broker.config;

import java.util.function.Function;

/**
 * Single typed setting.
 * */
public final class Setting<T> {
    private final String key;
    private final T defaultValue;
    private final Function<String, T> parser;
    
    public static Setting<Boolean> booleanSetting(String key, boolean defaultValue) {
        return new Setting<>(key, defaultValue, Boolean::parseBoolean);
    } 

    /**
     * Creates a new Setting instance
     * @param key the settings key for this setting.
     * @param defaultValue a default value.
     * @param parser a parser that parses the string rep into a complex datatype.
     */
    private Setting(String key, T defaultValue, Function<String, T> parser) {
        this.key = key;
        this.defaultValue = defaultValue;
        this.parser = parser;
    }
    
    public String key() {
        return key;
    }
    
    public T get(Settings settings) {
        final String value = settings.get(key);
        if (value == null) {
            return defaultValue;
        }
        try {
            return parser.apply(value);
        } catch (NumberFormatException ex) {
            String err = "Failed to parse value [" + value + "]" + " for setting [" + key + "]";
            throw new IllegalArgumentException(err, ex);
        }
    }
}
