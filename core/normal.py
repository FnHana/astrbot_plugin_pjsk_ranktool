import logging

from astrbot.core import AstrBotConfig
from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
    AiocqhttpMessageEvent,
)

logger = logging.getLogger(__name__)

from . import zhgz

class Normal:
    def __init__(self, config: AstrBotConfig):
        self.config = config

    async def set_room_num(self, event: AiocqhttpMessageEvent):
        """Set group name to the room number format."""
        group_id = int(event.get_group_id())
        room_num = event.message_str.strip()

        room = next(
            (
                r
                for r in self.config.get("room", [])
                if r.get("target_group_id") == group_id
            ),
            None,
        )
        if not room:
            logger.debug("Group %s not in room list, skipping", group_id)
            return

        tmpl = room.get("room_name_template", {})
        group_name1 = str(tmpl.get("group_name1", ""))
        group_name2 = str(tmpl.get("group_name2", ""))
        group_name_text = group_name1 + room_num + group_name2

        try:
            await event.bot.set_group_name(
                group_id=int(event.get_group_id()), group_name=str(group_name_text)
            )
            await event.send(event.plain_result(f"本群群名更新为：{group_name_text}"))
            logger.info("Updated group %s name to: %s", group_id, group_name_text)
        except Exception as e:
            logger.error("Failed to set group name for group %s: %s", group_id, e)
            await event.send(event.plain_result(f"修改群名失败：{e}"))

    async def del_room(self, event: AiocqhttpMessageEvent):
        rooms = self.config.get("room", [])
        group_id = int(event.get_group_id())
        room = next(
            (r for r in rooms if r.get("target_group_id") == group_id),
            None,
        )
        if not room:
            await event.send(event.plain_result("不是车队"))
            return
        rooms.remove(room)
        await event.send(event.plain_result("移除了车队"))
        self.config["room"] = rooms
        self.config.save_config()

    async def watch_ranking(self, event: AiocqhttpMessageEvent):
        """手动开启看榜采样"""
        _, msg = await zhgz.start_watch(region=zhgz.DEFAULT_REGION)
        await event.send(event.plain_result(msg))

    async def stop_watch_ranking(self, event: AiocqhttpMessageEvent):
        """手动停止看榜采样"""
        stopped = await zhgz.stop_watch(region=zhgz.DEFAULT_REGION)
        if stopped:
            await event.send(event.plain_result("已停止看榜"))
        else:
            await event.send(event.plain_result("当前未在看榜"))

    async def track_sk(self, event: AiocqhttpMessageEvent, rank: int):
        """跟踪指定排名：连接看榜采样，先返回当前信息再持续盯周回"""
        key = str(event.get_group_id() or event.get_sender_id())

        async def send(text: str):
            await event.send(event.plain_result(text))

        ok = await zhgz.start_track(
            key=key,
            rank=rank,
            region=zhgz.DEFAULT_REGION,
            send=send,
        )
        if not ok:
            logger.warning("周回跟踪启动失败: key=%s rank=%s", key, rank)

    async def stop_track_sk(self, event: AiocqhttpMessageEvent):
        """停止周回跟踪"""
        key = str(event.get_group_id() or event.get_sender_id())
        stopped = await zhgz.stop_track(key)
        if stopped:
            await event.send(event.plain_result("已停止跟踪"))
        else:
            await event.send(event.plain_result("当前没有正在进行的跟踪"))

    async def terminate(self):
        """插件卸载时停止所有后台任务"""
        await zhgz.stop_all()
