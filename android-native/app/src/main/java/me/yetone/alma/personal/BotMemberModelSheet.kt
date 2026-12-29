// Picking one room member's model by hand, from that member's own
// machine's list (T-421/T-425). The company helper offers the company
// machine's models only, the cloud helper the cloud's: model config is
// per-device, and a pick for one machine must never run on another's
// quota. Identity is device+bot throughout — both helpers are botId
// `alma` (T-422).

package me.yetone.alma.personal

import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.launch
import me.yetone.alma.app.AppModel
import me.yetone.alma.design.IosFont
import me.yetone.alma.design.IosRow
import me.yetone.alma.design.IosSection
import me.yetone.alma.design.IosSheet
import me.yetone.alma.design.LocalSectionFill
import me.yetone.alma.design.NavBar
import me.yetone.alma.design.NavTextButton
import me.yetone.alma.design.NavTitle
import me.yetone.alma.design.Spinner
import me.yetone.alma.design.Sym
import me.yetone.alma.design.Sys
import me.yetone.alma.design.T
import me.yetone.alma.design.Theme
import me.yetone.alma.design.iosBottomSafeArea
import androidx.compose.runtime.CompositionLocalProvider

/** The caption under a room member: where it runs and what it runs on.
 *  Only the member's own pick is named; unpicked is the device default,
 *  never the room's or this phone's model dressed up as its own. */
fun botMemberCaption(member: BotRoomMember): String =
    listOfNotNull(
        member.deviceName,
        member.modelLabel ?: L10nDeviceDefault,
        when (member.presenceState) {
            "suspect" -> "疑似离线"
            "online" -> "在线"
            "offline" -> "离线"
            else -> when (member.online) {
                true -> "在线"
                false -> "离线"
                null -> null
            }
        },
        if (member.queuedCount > 0) "排队中 ${member.queuedCount}" else null,
    ).joinToString(" · ")

// Kept as a plain string so the caption stays a pure function for tests;
// the sheet's own words go through L10n.
internal const val L10nDeviceDefault = "Device default"

/**
 * The model picker for one room member. The list is fetched from the
 * member's machine; picking stores device+bot on the roster and the next
 * dispatched turn uses it. An offline or old-version device is an
 * explicit error, never a substituted list.
 */
@Composable
fun BotMemberModelSheet(app: AppModel, room: BotRoom, member: BotRoomMember, onDismiss: () -> Unit) {
    val scope = rememberCoroutineScope()
    var models by remember(member.key) { mutableStateOf<List<MemberModelEntry>?>(null) }
    var error by remember(member.key) { mutableStateOf<String?>(null) }
    var busy by remember(member.key) { mutableStateOf(false) }
    // The pick as last confirmed by the computer, so the checkmark moves
    // only on a stored pick.
    var current by remember(member.key) { mutableStateOf(member.model) }

    LaunchedEffect(member.key) {
        val api = app.api ?: run { error = "Not connected"; return@LaunchedEffect }
        try {
            models = api.roomMemberModels(room.threadId, member)
        } catch (e: Throwable) {
            error = e.message ?: "Couldn't read that device's models."
        }
    }

    fun pick(model: String) {
        if (busy) return
        val api = app.api ?: return
        busy = true
        error = null
        scope.launch {
            try {
                api.setRoomMemberModel(room.threadId, member, model)
                current = model.ifEmpty { null }
                app.bots.refresh(api)
                onDismiss()
            } catch (e: Throwable) {
                error = e.message ?: "Couldn't save the model."
            } finally {
                busy = false
            }
        }
    }

    IosSheet(onDismiss = onDismiss, background = Theme.Surface.grouped, grabber = false) {
        CompositionLocalProvider(LocalSectionFill provides Sys.tertiarySystemBackground) {
            Box(Modifier.fillMaxSize()) {
                Column(
                    Modifier.fillMaxSize().verticalScroll(rememberScrollState())
                        .padding(top = 66.dp, bottom = 24.dp).iosBottomSafeArea(),
                ) {
                    error?.let {
                        T(it, IosFont.footnote, Theme.Text.destructive, Modifier.padding(horizontal = 24.dp, vertical = 6.dp))
                    }
                    IosSection(
                        header = "${member.name} model",
                        footer = member.deviceName?.let {
                            "Models on $it. The next turn uses the one you pick."
                        } ?: "The next turn uses the one you pick.",
                    ) {
                        IosRow(separator = true, onClick = { pick("") }) {
                            Column(Modifier.weight(1f)) {
                                T("Device default (no manual pick)", IosFont.body, Theme.Text.primary, maxLines = 1)
                                member.deviceName?.let {
                                    T(it, IosFont.caption, Sys.secondaryLabel, maxLines = 1)
                                }
                            }
                            if (current == null) Sym("checkmark", 15.dp, Theme.accent)
                        }
                        val list = models
                        when {
                            list == null && error == null -> IosRow(separator = false) {
                                Spinner(16.dp)
                                Spacer(Modifier.width(10.dp))
                                T("Asking that device for its models…", IosFont.body, Sys.secondaryLabel, maxLines = 1)
                            }
                            list != null && list.isEmpty() -> IosRow(separator = false) {
                                T("That device reported no models.", IosFont.body, Sys.secondaryLabel, maxLines = 1)
                            }
                            list != null -> list.forEachIndexed { idx, entry ->
                                IosRow(
                                    separator = idx < list.lastIndex,
                                    onClick = { pick(entry.key) },
                                ) {
                                    Column(Modifier.weight(1f)) {
                                        T(entry.name, IosFont.body, Theme.Text.primary, maxLines = 1)
                                        T(
                                            listOfNotNull(entry.providerName, entry.key).joinToString(" · "),
                                            IosFont.caption, Sys.secondaryLabel, maxLines = 1,
                                        )
                                    }
                                    if (current == entry.key) Sym("checkmark", 15.dp, Theme.accent)
                                }
                            }
                        }
                    }
                }
                NavBar(
                    title = { NavTitle("${member.name} model") },
                    trailing = { NavTextButton("Done", enabled = !busy) { onDismiss() } },
                )
            }
        }
    }
}
