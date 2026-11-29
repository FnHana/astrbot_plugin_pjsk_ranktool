import logging

from astrbot.api.event import filter
from astrbot.api.star import Context, Star, register
from astrbot.core import AstrBotConfig
from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
    AiocqhttpMessageEvent,
)
from data.plugins.astrbot_plugin_qqadmin.permission import (
    PermLevel,
    perm_manager,
    perm_required,
)

from .core import Normal

logger = logging.getLogger(__name__)


@register(
    "astrbot_plugin_pjsk_ranktool",
    "FnHana",
    "A PJSK (Project Sekai) ranking helper plugin.",
    "1.0.0",
)
class PjskListHelperPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        self.normal: Normal | None = None

    async def initialize(self):
        self.normal = Normal(self.config)
        logger.info(
            "pjsk_listhelper initialized with target_group_id=%s",
            self.config.get("target_group_id", "N/A"),
        )

    @filter.event_message_type(filter.EventMessageType.GROUP_MESSAGE)
    @filter.regex(r"^\d{5}$")
    @filter.platform_adapter_type(filter.PlatformAdapterType.AIOCQHTTP)
    async def set_room_num(self, event: AiocqhttpMessageEvent):
        """Set group name using a 5-digit room number."""
        await self.normal.set_room_num(event)

    @filter.command("车队")
    @perm_required(PermLevel.MEMBER)
    async def set_room(
        self,
        event: AiocqhttpMessageEvent,
        group_name1: str | int | None = "",
        group_name2: str | int | None = "",
    ):
        """Set room name template. Usage: 车队 [前缀] [后缀]"""

        if group_name1 == "/":
            group_name1 = ""

        rooms = self.config.get("room", [])
        group_id = int(event.get_group_id())
        room = next((r for r in rooms if r.get("target_group_id") == group_id), None)
        if room:
            room["room_name_template"] = {
                "group_name1": group_name1,
                "group_name2": group_name2,
            }
            await event.send(
                event.plain_result(f"修改车队 {group_name1}【车牌号】{group_name2}")
            )
        else:
            rooms.append(
                {
                    "__template_key": "default",
                    "target_group_id": group_id,
                    "room_name_template": {
                        "group_name1": group_name1,
                        "group_name2": group_name2,
                    },
                }
            )
            await event.send(
                event.plain_result(f"标记车队 {group_name1}【车牌号】{group_name2}")
            )
        self.config["room"] = rooms
        self.config.save_config()

    @filter.command("移除车队")
    @perm_required(PermLevel.MEMBER)
    async def del_room(self, event: AiocqhttpMessageEvent):
        await self.normal.del_room(event)

    async def terminate(self):
        """Cleanup when the plugin is unloaded."""
        if self.normal:
            await self.normal.terminate()

    @filter.command("看榜")
    async def watch_ranking(self, event: AiocqhttpMessageEvent):
        """开启看榜采样"""
        await self.normal.watch_ranking(event)

    @filter.command("停止看榜")
    async def stop_watch_ranking(self, event: AiocqhttpMessageEvent):
        """停止看榜采样"""
        await self.normal.stop_watch_ranking(event)

    @filter.command("周回跟踪")
    async def track_sk(self, event: AiocqhttpMessageEvent, rank: int):
        """周回跟踪 [排名]"""
        if rank <= 0 or rank > 100:
            await event.send(event.plain_result("啊？"))
            return
        await self.normal.track_sk(event, rank)

    @filter.command("停止跟踪")
    async def stop_track_sk(self, event: AiocqhttpMessageEvent):
        """停止周回跟踪"""
        await self.normal.stop_track_sk(event)
