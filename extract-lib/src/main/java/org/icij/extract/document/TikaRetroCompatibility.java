package org.icij.extract.document;

import org.apache.tika.metadata.TikaCoreProperties;

import java.lang.module.ModuleDescriptor.Version;
import java.util.List;

/**
 * Keeps embed ids stable across Tika upgrades: a document indexed with an older Tika must resolve to the id it was
 * indexed with when its root is parsed again with the current Tika.
 * <p>
 * Compatibilities add up: a document indexed with a given Tika lived through every later change, so it goes through
 * every compatibility whose last legacy version is at least its own. They are undone from the newest change to the
 * oldest, each one turning the value of the Tika after it into the value of the Tika before it.
 */
final class TikaRetroCompatibility {
    private static final List<TikaCompatibility> NEWEST_FIRST_COMPATIBILITIES = List.of(new Tika330Compatibility());

    private TikaRetroCompatibility() {}

    static String resourceNameAsIndexed(final EmbeddedTikaDocument embed) {
        String name = embed.getMetadata().get(TikaCoreProperties.RESOURCE_NAME_KEY);
        for (final TikaCompatibility compatibility : NEWEST_FIRST_COMPATIBILITIES) {
            if (isNeededFor(compatibility, embed)) {
                name = compatibility.resourceName(embed, name);
            }
        }
        return name;
    }

    // The cheap structural check comes first, so the walk up to the root only happens for embeds it applies to.
    private static boolean isNeededFor(final TikaCompatibility compatibility, final EmbeddedTikaDocument embed) {
        if (!compatibility.appliesTo(embed)) {
            return false;
        }
        final Version indexingVersion = rootOf(embed).getTikaVersion();
        return indexingVersion.compareTo(compatibility.lastLegacyVersion()) <= 0;
    }

    private static TikaDocument rootOf(final EmbeddedTikaDocument embed) {
        final TikaDocument parent = embed.getParent();
        if (parent instanceof EmbeddedTikaDocument embeddedParent) {
            return rootOf(embeddedParent);
        }
        return parent;
    }
}
