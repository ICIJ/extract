package org.icij.extract.document;

import java.lang.module.ModuleDescriptor.Version;

/**
 * A Tika change that altered embed ids, and how to reproduce the behavior from before it, so that a document
 * indexed with an older Tika keeps resolving to its indexed id. One implementation per change, named after the
 * last Tika version with the old behavior.
 * This interface can be augmented if other elements that serve to craft the id are impacted by a Tika version bump.
 */
interface TikaCompatibility {
    /** Documents indexed with this Tika version or an earlier one need this compatibility. */
    Version lastLegacyVersion();

    /**
     * Whether the change touches this embed at all. Checked before the indexing version, so it must stay cheap: it
     * runs for every embed, while reading the version walks up to the root.
     */
    boolean appliesTo(EmbeddedTikaDocument embed);

    /** The resourceName this older Tika gave an embed it {@link #appliesTo applies to}. */
    String resourceName(EmbeddedTikaDocument embed, String currentName);
}
