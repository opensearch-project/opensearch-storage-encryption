/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store;

import java.util.concurrent.atomic.AtomicBoolean;

import org.opensearch.cluster.metadata.CryptoMetadata;
import org.opensearch.common.Randomness;
import org.opensearch.common.crypto.DataKeyPair;
import org.opensearch.common.crypto.MasterKeyProvider;
import org.opensearch.plugins.CryptoKeyProviderPlugin;
import org.opensearch.plugins.Plugin;

/**
 * A key provider ({@code toggleable}) that tests can make unreachable: while {@link #UNREACHABLE} is
 * set, generating and decrypting keys fails with an error the plugin classifies as transient, as when
 * the key service is down. Shared by every node in the JVM.
 */
public class ToggleableKeyProviderPlugin extends Plugin implements CryptoKeyProviderPlugin {

    public static final String TYPE = "toggleable";

    public static final AtomicBoolean UNREACHABLE = new AtomicBoolean(false);

    @Override
    public MasterKeyProvider createKeyProvider(CryptoMetadata cryptoMetadata) {
        return new MasterKeyProvider() {
            @Override
            public DataKeyPair generateDataPair() {
                failIfUnreachable();
                byte[] key = new byte[32];
                Randomness.get().nextBytes(key);
                // The "encrypted" key is the key itself, so decryptKey can return its input.
                return new DataKeyPair(key, key.clone());
            }

            @Override
            public byte[] decryptKey(byte[] encryptedKey) {
                failIfUnreachable();
                return encryptedKey;
            }

            @Override
            public String getKeyId() {
                return "toggleable-key";
            }

            @Override
            public java.util.Map<String, String> getEncryptionContext() {
                return java.util.Map.of();
            }

            @Override
            public void close() {}
        };
    }

    private static void failIfUnreachable() {
        if (UNREACHABLE.get()) {
            throw new IllegalStateException("Key service unreachable");
        }
    }

    @Override
    public String type() {
        return TYPE;
    }
}
