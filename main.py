import asyncio
import logging
import os
import re
import secrets
import sqlite3
import time
from contextlib import suppress
from datetime import datetime, timezone
from pathlib import Path

from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandObject
from aiogram.enums import ChatMemberStatus
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramRetryAfter
from aiogram.types import CallbackQuery, ChatJoinRequest, InlineKeyboardButton, InlineKeyboardMarkup, Message, ChatMemberUpdated, MessageOriginChannel
# В Environment задайте только BOT_TOKEN. Остальные настройки — в коде.
BOT_TOKEN = os.getenv('BOT_TOKEN', '').strip()
SOURCE_CHANNEL_URL = 'https://t.me/+AEug_gnCzzI3OGM0'
DATABASE_PATH = Path('bot.db')
# На Render без диска bot.db стирается при каждом деплое. Чтобы привязка и /vld не слетали,
# впишите сюда id канала (бот пришлёт его при привязке) и юзернеймы без @, например ['usshd', 'delpevx'].
SOURCE_CHANNEL_ID = None
VLD_USERNAMES = []
PORT = 10000
REQUEST_TIMEOUT = 300
RECHECK_INTERVAL = 15

router = Router()
# Ограниченное число блокировок: память не растёт с числом пользователей.
locks = [asyncio.Lock() for _ in range(128)]

GATE_TEXT = (
    'Подпишитесь так же на Flow Games после этого админ одобрит вашу заявку в Kitagawa Games'
)


def init_db():
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute('''CREATE TABLE IF NOT EXISTS pending_requests (
            user_id INTEGER NOT NULL, target_chat_id INTEGER NOT NULL,
            created_at TEXT NOT NULL, token TEXT, checked_at REAL DEFAULT 0,
            PRIMARY KEY (user_id, target_chat_id))''')
        columns = {row[1] for row in db.execute('PRAGMA table_info(pending_requests)')}
        if 'token' not in columns:
            db.execute('ALTER TABLE pending_requests ADD COLUMN token TEXT')
        if 'checked_at' not in columns:
            db.execute('ALTER TABLE pending_requests ADD COLUMN checked_at REAL DEFAULT 0')
        # Старые ожидающие заявки уже прошли первоначальную проверку.
        for name, definition in (
            ('deadline', 'REAL'), ('next_check', 'REAL DEFAULT 0'),
            ('state', "TEXT DEFAULT 'waiting'"),
        ):
            if name not in columns:
                db.execute(f'ALTER TABLE pending_requests ADD COLUMN {name} {definition}')
        for user_id, target_id, created_at in db.execute(
            'SELECT user_id,target_chat_id,created_at FROM pending_requests WHERE deadline IS NULL'
        ).fetchall():
            deadline = datetime.fromisoformat(created_at).replace(tzinfo=timezone.utc).timestamp() + REQUEST_TIMEOUT
            db.execute('UPDATE pending_requests SET deadline=? WHERE user_id=? AND target_chat_id=?',
                       (deadline, user_id, target_id))
        db.execute('CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS vld_users (username TEXT PRIMARY KEY)')
        db.execute('CREATE INDEX IF NOT EXISTS pending_due ON pending_requests(target_chat_id,next_check)')


def pending(user_id, target_chat_id):
    with sqlite3.connect(DATABASE_PATH) as db:
        db.row_factory = sqlite3.Row
        return db.execute('SELECT * FROM pending_requests WHERE user_id=? AND target_chat_id=?', (user_id, target_chat_id)).fetchone()


def save_pending(user_id, target_chat_id, token, created_at=None, state='waiting'):
    created_at = created_at or datetime.now(timezone.utc)
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("""INSERT INTO pending_requests
            (user_id,target_chat_id,created_at,token,checked_at,deadline,next_check,state)
            VALUES (?,?,?,?,0,?,0,?) ON CONFLICT(user_id,target_chat_id) DO UPDATE SET
            created_at=excluded.created_at, token=excluded.token, checked_at=0,
            deadline=excluded.deadline, next_check=0, state=excluded.state""",
            (user_id, target_chat_id, created_at.isoformat(), token,
             created_at.timestamp() + REQUEST_TIMEOUT, state))


def update_pending(user_id, target_chat_id, **values):
    allowed = {'state', 'next_check', 'checked_at'}
    if not values or not set(values) <= allowed:
        raise ValueError('Invalid pending update')
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute('UPDATE pending_requests SET ' + ','.join(f'{key}=?' for key in values)
                   + ' WHERE user_id=? AND target_chat_id=?',
                   (*values.values(), user_id, target_chat_id))


def delete_pending(user_id, target_chat_id):
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute('DELETE FROM pending_requests WHERE user_id=? AND target_chat_id=?', (user_id, target_chat_id))


def vld_add(username):
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute('INSERT OR IGNORE INTO vld_users(username) VALUES (?)', (username.lower(),))


def vld_remove(username):
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute('DELETE FROM vld_users WHERE username=?', (username.lower(),))


def vld_has(username):
    if not username:
        return False
    if username.lower() in {u.lower().lstrip('@') for u in VLD_USERNAMES}:
        return True
    with sqlite3.connect(DATABASE_PATH) as db:
        return db.execute('SELECT 1 FROM vld_users WHERE username=?', (username.lower(),)).fetchone() is not None


def subscription_keyboard(token=None):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text='Подписаться на Flow Games', url=SOURCE_CHANNEL_URL)],
    ])


def source_channel_id():
    if SOURCE_CHANNEL_ID is not None:
        return int(SOURCE_CHANNEL_ID)
    with sqlite3.connect(DATABASE_PATH) as db:
        row = db.execute("SELECT value FROM settings WHERE key='source_channel_id'").fetchone()
    return int(row[0]) if row else None


def bind_source(chat_id):
    # Вызывается после проверки прав администратора.
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("INSERT INTO settings(key,value) VALUES ('source_channel_id',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(chat_id),))
    return source_channel_id() == chat_id


@router.message(F.chat.type == 'private', Command('start'))
async def start_handler(message: Message):
    # Бот пишет пользователю только при обработке заявки.
    return


async def check_bot_admin(bot, message):
    # Командами /vld и /unvld может пользоваться только админ основного канала.
    # Возвращает True или отвечает пользователю, почему доступ не дан.
    if message.from_user is None:
        return False
    source_id = source_channel_id()
    if source_id is None:
        await message.answer('Основной канал не привязан. Перешлите мне любой пост из канала (вы и бот должны быть там админами).')
        return False
    try:
        member = await bot.get_chat_member(source_id, message.from_user.id)
    except TelegramAPIError:
        logging.exception('Не удалось проверить права администратора')
        await message.answer('Не удалось проверить ваши права в основном канале. Проверьте, что бот там админ.')
        return False
    if member.status not in {ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR}:
        await message.answer('Команда доступна только администраторам основного канала.')
        return False
    return True


def parse_usernames(text):
    return list(dict.fromkeys(re.findall(r'@?([A-Za-z][A-Za-z0-9_]{3,31})', text or '')))


@router.message(F.chat.type == 'private', Command('vld'))
async def vld_handler(message: Message, command: CommandObject, bot: Bot):
    if not await check_bot_admin(bot, message):
        return
    names = parse_usernames(command.args)
    if not names:
        await message.answer('Использование: /vld @username (можно несколько через пробел)')
        return
    for name in names:
        vld_add(name)
    await message.answer('Буду автоматически принимать: ' + ', '.join('@' + n for n in names))


@router.message(F.chat.type == 'private', Command('unvld'))
async def unvld_handler(message: Message, command: CommandObject, bot: Bot):
    if not await check_bot_admin(bot, message):
        return
    names = parse_usernames(command.args)
    if not names:
        await message.answer('Использование: /unvld @username')
        return
    for name in names:
        vld_remove(name)
    await message.answer('Убрал из автоприёма: ' + ', '.join('@' + n for n in names))


@router.message(F.chat.type == 'private', F.forward_origin)
async def source_forward_handler(message: Message, bot: Bot):
    # Перепривязка требует прав администратора в старом и новом каналах.
    origin = message.forward_origin
    if not isinstance(origin, MessageOriginChannel) or message.from_user is None:
        return
    source_id = origin.chat.id
    current = source_channel_id()
    admins = {ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR}
    try:
        member = await bot.get_chat_member(source_id, bot.id)
        if member.status not in admins:
            return
        sender = await bot.get_chat_member(source_id, message.from_user.id)
        if sender.status not in admins:
            return
        if current is not None and current != source_id:
            previous_sender = await bot.get_chat_member(current, message.from_user.id)
            if previous_sender.status not in admins:
                await message.answer('Для перепривязки нужны права администратора старого и нового каналов.')
                return
    except TelegramAPIError:
        logging.exception('Не удалось проверить права для привязки канала')
        await message.answer('Не удалось проверить права. Бот и вы должны быть администраторами канала; при перепривязке нужен доступ и к старому каналу.')
        return
    if bind_source(source_id):
        logging.info('Основной канал привязан пересланным постом')
        await message.answer(f'Канал привязан. Подписка теперь проверяется в нём.\nID канала: {source_id}')


@router.my_chat_member()
async def bot_membership_handler(event: ChatMemberUpdated, bot: Bot):
    # По ссылке можно распознать канал, только если Telegram вернул именно эту ссылку.
    # Если ссылка чужая или дополнительная, перешлите боту пост из канал андроид игр.
    if source_channel_id() is not None or event.chat.type != 'channel':
        return
    if event.new_chat_member.status not in {ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR}:
        return
    try:
        chat = await bot.get_chat(event.chat.id)
        if chat.invite_link == SOURCE_CHANNEL_URL:
            bind_source(chat.id)
    except TelegramAPIError:
        logging.exception('Автоматическая привязка не удалась; перешлите боту пост из канал андроид игр')


async def user_is_subscribed(bot, user_id):
    # Ошибка API должна оставаться ошибкой, а не превращаться в «не подписан».
    source_id = source_channel_id()
    if source_id is None:
        raise RuntimeError('Перешлите боту пост из канал андроид игр')
    member = await bot.get_chat_member(source_id, user_id)
    return member.status in {ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.MEMBER} or (
        member.status == ChatMemberStatus.RESTRICTED and bool(getattr(member, 'is_member', False)))


async def safe_send(bot, chat_id, text, reply_markup=None):
    try:
        await bot.send_message(chat_id, text, reply_markup=reply_markup)
    except TelegramAPIError:
        logging.exception('Не удалось отправить сообщение пользователю')


def request_missing(error):
    reason = str(error).upper()
    return any(code in reason for code in ('HIDE_REQUESTER_MISSING', 'USER_ALREADY_PARTICIPANT'))


async def process_pending_locked(bot, user_id, target_chat_id):
    """Вызывается только под блокировкой пользователя; одна точка принятия/отказа."""
    row = pending(user_id, target_chat_id)
    if not row:
        return 'missing'
    if source_channel_id() is None or target_chat_id == source_channel_id():
        return 'unconfigured'
    now = time.time()
    try:
        if row['state'] == 'declining':
            subscribed = False
        else:
            subscribed = await user_is_subscribed(bot, user_id)
        if row['state'] == 'unverified':
            # Повторная начальная проверка после сбоя API подчиняется тому же правилу.
            if subscribed:
                update_pending(user_id, target_chat_id, state='declining')
                subscribed = False
            else:
                update_pending(user_id, target_chat_id, state='waiting')
            row = pending(user_id, target_chat_id)
        if subscribed:
            await bot.approve_chat_join_request(target_chat_id, user_id)
            delete_pending(user_id, target_chat_id)
            return 'approved'
        if row['state'] == 'declining':
            # Отказ только если человек был подписан ещё до заявки. По таймауту больше не отклоняем.
            update_pending(user_id, target_chat_id, state='declining')
            await bot.decline_chat_join_request(target_chat_id, user_id)
            delete_pending(user_id, target_chat_id)
            return 'declined'
        update_pending(user_id, target_chat_id, next_check=now + RECHECK_INTERVAL)
        return 'waiting'
    except TelegramRetryAfter as error:
        update_pending(user_id, target_chat_id, next_check=time.time() + error.retry_after + 1)
        logging.warning('Telegram просит подождать %s сек.', error.retry_after)
    except TelegramBadRequest as error:
        if request_missing(error):
            delete_pending(user_id, target_chat_id)
            return 'missing'
        update_pending(user_id, target_chat_id, next_check=time.time() + RECHECK_INTERVAL)
        logging.exception('Не удалось обработать заявку %s', user_id)
    except TelegramAPIError:
        update_pending(user_id, target_chat_id, next_check=time.time() + RECHECK_INTERVAL)
        logging.exception('Временная ошибка обработки заявки %s', user_id)
    return 'error'


@router.chat_join_request()
async def join_request_handler(request: ChatJoinRequest, bot: Bot):
    target_chat_id = request.chat.id
    if request.chat.type not in {'channel', 'supergroup'} or request.chat.username:
        return
    if target_chat_id == source_channel_id():
        return
    user_id = request.from_user.id
    async with locks[user_id % len(locks)]:
        if vld_has(request.from_user.username):
            # Пользователь из /vld принимается сразу, без проверки подписки.
            try:
                await bot.approve_chat_join_request(target_chat_id, user_id)
            except TelegramAPIError:
                logging.exception('Не удалось автоматически принять %s', user_id)
            else:
                delete_pending(user_id, target_chat_id)
            return
        row = pending(user_id, target_chat_id)
        if row and datetime.fromisoformat(row['created_at']) >= request.date:
            # Повторная доставка не продлевает таймер.
            await process_pending_locked(bot, user_id, target_chat_id)
            return
        token = secrets.token_hex(8)
        save_pending(user_id, target_chat_id, token, request.date, state='unverified')
        if source_channel_id() is None:
            logging.warning('Нужна привязка канал андроид игр: перешлите боту пост из канал андроид игр')
            return
        try:
            subscribed = await user_is_subscribed(bot, user_id)
        except TelegramRetryAfter as error:
            update_pending(user_id, target_chat_id, next_check=time.time() + error.retry_after + 1)
            logging.exception('Не удалось выполнить начальную проверку')
            await safe_send(bot, request.user_chat_id, 'Сейчас не удалось проверить подписку. Бот повторит попытку автоматически.')
            return
        except TelegramAPIError:
            logging.exception('Не удалось выполнить начальную проверку')
            await safe_send(bot, request.user_chat_id, 'Сейчас не удалось проверить подписку. Бот повторит попытку автоматически.')
            return
        if subscribed:
            update_pending(user_id, target_chat_id, state='declining')
            await process_pending_locked(bot, user_id, target_chat_id)
            return
        update_pending(user_id, target_chat_id, state='waiting', next_check=time.time() + RECHECK_INTERVAL)
        await safe_send(bot, request.user_chat_id, GATE_TEXT, subscription_keyboard(token))


@router.chat_member()
async def membership_handler(event: ChatMemberUpdated, bot: Bot):
    user_id = event.new_chat_member.user.id
    async with locks[user_id % len(locks)]:
        if event.chat.id == source_channel_id():
            with sqlite3.connect(DATABASE_PATH) as db:
                targets = db.execute('SELECT target_chat_id FROM pending_requests WHERE user_id=?', (user_id,)).fetchall()
            for (target_chat_id,) in targets:
                row = pending(user_id, target_chat_id)
                if row and row['next_check'] <= time.time() + RECHECK_INTERVAL:
                    await process_pending_locked(bot, user_id, target_chat_id)
        elif event.new_chat_member.status in {ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR}:
            delete_pending(user_id, event.chat.id)


async def sweep_once(bot):
    if source_channel_id() is None:
        return
    with sqlite3.connect(DATABASE_PATH) as db:
        users = db.execute('SELECT user_id,target_chat_id FROM pending_requests WHERE next_check<=? ORDER BY next_check LIMIT 200',
                           (time.time(),)).fetchall()
    for user_id, target_chat_id in users:
        async with locks[user_id % len(locks)]:
            row = pending(user_id, target_chat_id)
            if row and row['next_check'] <= time.time():
                await process_pending_locked(bot, user_id, target_chat_id)
        await asyncio.sleep(0.1)


async def pending_worker(bot):
    while True:
        try:
            await sweep_once(bot)
        except Exception:
            logging.exception('Ошибка фоновой обработки; следующая попытка через 2 секунды')
        await asyncio.sleep(2)


@router.callback_query((F.data == 'check_subscription') | F.data.startswith('check:'))
async def check_subscription_handler(callback: CallbackQuery, bot: Bot):
    # Поддержка старых кнопок: закрываем индикатор без текста и всплывающих окон.
    with suppress(TelegramAPIError):
        await callback.answer()
    user_id = callback.from_user.id
    lock = locks[user_id % len(locks)]
    if lock.locked():
        return
    async with lock:
        with sqlite3.connect(DATABASE_PATH) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute('SELECT * FROM pending_requests WHERE user_id=?', (user_id,)).fetchall()
        row = next((r for r in rows if callback.data == 'check:' + str(r['token'])), None)
        if callback.data == 'check_subscription' and len(rows) == 1:
            row = rows[0]
        if not row:
            return
        now = time.time()
        if now - (row['checked_at'] or 0) < 3 or row['next_check'] > now + RECHECK_INTERVAL:
            return
        target_chat_id = row['target_chat_id']
        update_pending(user_id, target_chat_id, checked_at=now)
        await process_pending_locked(bot, user_id, target_chat_id)


async def validate_access(bot):
    await bot.get_me()
    source_id = source_channel_id()
    if source_id is None:
        logging.warning('Добавьте бота администратором канал андроид игр и перешлите боту пост из канала')
    else:
        member = await bot.get_chat_member(source_id, bot.id)
        if member.status not in {ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR}:
            raise RuntimeError('Бот должен быть администратором канал андроид игр')


async def health_handler(_):
    return web.Response(text='OK')


async def start_health_server():
    if PORT <= 0:
        return None
    app = web.Application()
    app.router.add_get('/', health_handler)
    app.router.add_get('/health', health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, '0.0.0.0', PORT).start()
    return runner


async def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)s | %(message)s')
    if not BOT_TOKEN:
        raise RuntimeError('Задайте BOT_TOKEN в переменных окружения (Environment)')
    init_db()
    bot = Bot(BOT_TOKEN)
    dispatcher = Dispatcher()
    dispatcher.include_router(router)
    runner = None
    worker = None
    try:
        await validate_access(bot)
        runner = await start_health_server()
        await bot.delete_webhook(drop_pending_updates=False)
        worker = asyncio.create_task(pending_worker(bot))
        await dispatcher.start_polling(bot, allowed_updates=dispatcher.resolve_used_update_types())
    finally:
        if worker is not None:
            worker.cancel()
            with suppress(asyncio.CancelledError):
                await worker
        if runner is not None:
            await runner.cleanup()
        await bot.session.close()


if __name__ == '__main__':
    asyncio.run(main())
