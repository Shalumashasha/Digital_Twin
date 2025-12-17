//working final

package com.eminds.config;

public interface ConfigurationSource {
    /**
     * Loads configuration from the given arguments
     *
     * @param args Command line arguments or configuration parameters
     * @return AppConfig object containing the loaded configuration
     * @throws IllegalArgumentException if configuration cannot be loaded or is invalid
     */
    AppConfig loadConfig(String[] args) throws IllegalArgumentException;

    /**
     * Optional method to reload configuration
     *
     * @param source Configuration source (file path, URL, etc.)
     * @return AppConfig object containing the reloaded configuration
     * @throws IllegalArgumentException if configuration cannot be reloaded
     */
    default AppConfig reloadConfig(String source) throws IllegalArgumentException {
        return loadConfig(new String[]{source});
    }

    /**
     * Optional method to validate configuration without loading
     *
     * @param args Configuration arguments to validate
     * @return true if configuration is valid, false otherwise
     */
    default boolean validate(String[] args) {
        try {
            AppConfig config = loadConfig(args);
            return config != null;
        } catch (Exception e) {
            return false;
        }
    }
}