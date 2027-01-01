package vg.civcraft.mc.namelayer.rabbitmq;

import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import net.civmc.namelayer.sync.NameLayerInvalidationMessage;
import net.civmc.namelayer.sync.NameLayerWriteRequest;
import net.civmc.namelayer.sync.NameLayerWriteResponse;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.event.ClickEvent;
import net.kyori.adventure.text.event.HoverEvent;
import net.kyori.adventure.text.format.NamedTextColor;
import org.bukkit.Bukkit;
import org.bukkit.entity.Player;
import vg.civcraft.mc.civmodcore.dao.ManagedDatasource;
import vg.civcraft.mc.namelayer.GroupManager;
import vg.civcraft.mc.namelayer.NameLayerAPI;
import vg.civcraft.mc.namelayer.NameLayerPlugin;
import vg.civcraft.mc.namelayer.group.AutoAcceptHandler;
import vg.civcraft.mc.namelayer.group.DefaultGroupHandler;
import vg.civcraft.mc.namelayer.local.NameLayerWriteCoordinator;

/**
 * Writes directly to the database from this Paper server. No proxy or RabbitMQ is involved.
 * All writes run one at a time on a single background thread, and caches are refreshed after each commit.
 */
public final class NameLayerWriteClient implements AutoCloseable {

    private final NameLayerPlugin plugin;
    private final NameLayerWriteCoordinator coordinator;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(
        runnable -> new Thread(runnable, "NameLayer-writer"));

    public NameLayerWriteClient(final NameLayerPlugin plugin, final ManagedDatasource db) {
        this.plugin = plugin;
        this.coordinator = new NameLayerWriteCoordinator(db, this::applyInvalidation, this::notifyInvitee,
            plugin.getSLF4JLogger());
    }

    public CompletableFuture<NameLayerWriteResponse> send(final NameLayerWriteRequest request) {
        return CompletableFuture.supplyAsync(() -> coordinator.handle(request), executor);
    }

    private void applyInvalidation(final NameLayerInvalidationMessage invalidation) {
        try {
            if (invalidation.requiresFullResync()) {
                GroupManager.fullResyncCache();
                return;
            }
            if (!invalidation.affectedGroupIds().isEmpty()
                && !GroupManager.reloadGroupsById(new ArrayList<>(invalidation.affectedGroupIds()))) {
                GroupManager.fullResyncCache();
            }
            final DefaultGroupHandler defaults = NameLayerPlugin.getDefaultGroupHandler();
            if (defaults != null) {
                for (final Map.Entry<UUID, String> entry : invalidation.defaultGroupAssignments().entrySet()) {
                    defaults.applyAssignment(entry.getKey(), entry.getValue());
                }
                invalidation.defaultGroupClears().forEach(defaults::applyClear);
            }
            final AutoAcceptHandler autoAccept = NameLayerPlugin.getAutoAcceptHandler();
            if (autoAccept != null) {
                invalidation.autoAcceptAssignments().forEach(autoAccept::applyAssignment);
            }
        } catch (final RuntimeException exception) {
            // the database write is already committed, so do not report it as failed
            plugin.getLogger().log(Level.SEVERE, "NameLayer cache refresh failed; restart to reload groups", exception);
        }
    }

    private void notifyInvitee(final NameLayerWriteCoordinator.Invitation invitation) {
        if (!plugin.isEnabled()) {
            return;
        }
        Bukkit.getScheduler().runTask(plugin, () -> {
            final Player player = Bukkit.getPlayer(invitation.invitee());
            if (player == null) {
                return;
            }
            final String group = invitation.groupName();
            if (invitation.autoAccepted()) {
                player.sendMessage(Component.text("You have auto-accepted an invite to the group: " + group,
                    NamedTextColor.GREEN));
                return;
            }
            final String by = invitation.showInviter()
                ? " by " + NameLayerAPI.getCurrentName(invitation.inviter())
                : "";
            player.sendMessage(Component.text("You have been invited to the group " + group + by + ".\n"
                    + "Click this message to accept. To always accept invites, run /autoaccept", NamedTextColor.GREEN)
                .clickEvent(ClickEvent.runCommand("/nlag " + group))
                .hoverEvent(HoverEvent.showText(Component.text("Click to accept"))));
        });
    }

    @Override
    public void close() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(15, TimeUnit.SECONDS)) {
                plugin.getLogger().warning("NameLayer writes were still running at shutdown");
            }
        } catch (final InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
