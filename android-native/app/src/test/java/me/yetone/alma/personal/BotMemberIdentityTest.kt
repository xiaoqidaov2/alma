package me.yetone.alma.personal

import me.yetone.alma.support.JsonValue
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * Member identity is device+bot (T-422/T-425): the cloud helper and the
 * company helper are both botId `alma`, on different machines, with
 * different models. Nothing may merge them.
 */
class BotMemberIdentityTest {
    private fun json(s: String): JsonValue = requireNotNull(JsonValue.parse(s))

    private val room = BotRoom.from(
        json(
            """
            {"threadId":"r1","title":"指挥部","members":[
              {"botId":"alma","slug":"alma","name":"云端助手","role":"member",
               "memberKey":"dev-cloud:alma","deviceId":"dev-cloud","deviceName":"htch-runtime",
               "online":true,"model":"magpie:auto/deepseek-v4.1-flash"},
              {"botId":"alma","slug":"company-alma","name":"公司助手","role":"member",
               "memberKey":"dev-company:alma","deviceId":"dev-company","deviceName":"DESKTOP-BGE6NP7",
               "remote":true,"online":true,"model":"magpie:cctq/gpt-6.2-sol"}
            ],"runtime":{"thinkingBotIds":["dev-company:alma"]}}
            """.trimIndent(),
        ),
    )!!

    @Test fun membersCarryDeviceAndOwnModel() {
        val (cloud, company) = room.members
        assertEquals("dev-cloud:alma", cloud.key)
        assertEquals("htch-runtime", cloud.deviceName)
        assertEquals("auto/deepseek-v4.1-flash", cloud.modelLabel)
        assertEquals("dev-company:alma", company.key)
        assertEquals("DESKTOP-BGE6NP7", company.deviceName)
        assertEquals("cctq/gpt-6.2-sol", company.modelLabel)
        assertTrue(botMemberCaption(company).contains("DESKTOP-BGE6NP7"))
        assertTrue(botMemberCaption(cloud).contains("htch-runtime"))
    }

    @Test fun thinkingNamesOnlyTheThinkingDevice() {
        // Remote lane thinks as device:bot; the host member as bare botId.
        assertEquals(listOf("公司助手"), room.authors(listOf("dev-company:alma")).map { it.name })
        assertEquals(listOf("云端助手"), room.authors(listOf("alma")).map { it.name })
        assertEquals(
            listOf("dev-company:alma"),
            room.authors(room.thinkingBotIds.orEmpty()).map { it.key },
        )
    }

    @Test fun runtimeIdMatchingNeverCrossesDevices() {
        val (cloud, company) = room.members
        assertTrue(company.matchesRuntimeId("dev-company:alma"))
        assertFalse(company.matchesRuntimeId("alma"))
        assertFalse(cloud.matchesRuntimeId("dev-company:alma"))
        assertTrue(cloud.matchesRuntimeId("alma"))
    }

    @Test fun authorCarriesDeviceAndModel() {
        val author = BotAuthorMeta.from(
            json(
                """{"botId":"alma","slug":"alma","name":"云端助手","deviceId":"dev-cloud",
                    "deviceName":"htch-runtime","memberKey":"dev-cloud:alma",
                    "model":"magpie:auto/deepseek-v4.1-flash","modelName":"Deepseek-V4.1-Flash"}""",
            ),
        )!!
        assertEquals("dev-cloud:alma", author.key)
        assertEquals("htch-runtime · Deepseek-V4.1-Flash", author.deviceModel)
    }

    @Test fun unpickedMemberIsDeviceDefaultNotRoomModel() {
        val member = BotRoomMember.from(
            json("""{"botId":"alma","slug":"company-alma","name":"公司助手","deviceId":"dev-company","deviceName":"DESKTOP-BGE6NP7","remote":true}"""),
        )!!
        assertEquals(null, member.modelLabel)
        assertTrue(botMemberCaption(member).contains("Device default"))
    }
}
