# alice_say

Консольная утилита для станций Яндекса (quasar / YandexIO): отправляет фразу Алисе,
как команда `q` в `q cli` (`maind --cli`), и станция её произносит.
Без зависимостей, собрана статически — работает на разных моделях (arm64 / armhf).

## Сборка (WSL)
```
sh build.sh      # -> bin/alice_say.arm64, bin/alice_say.armhf
```

## Использование
```
alice_say [опции] <фраза...>        # фраза может быть и в stdin
alice_say привет                    # Алисе уходит "повтори за мной привет"
alice_say -q "сколько времени" -j   # запрос как есть, напечатать ответ ("21:45.")
alice_say -v -w "прямая озвучка"    # прямой TTS (START_VOCALIZE), ждать конца речи
alice_say -x                        # остановить текущую речь
```
Опции: `-P <префикс>` (вместо «повтори за мной»), `-a` (для `-v` — в очередь, а не прерывать),
`-w` (ждать конца речи), `-t <с>` ждать ответа на запрос (60), `-T <с>` ждать конца речи (60),
`-p <порт>`, `-c <quasar.cfg>`, `-H <хост>`, `-L` (старый формат IPC), `-V`/`-VV` (лог / hex-дамп).

Коды выхода: 0 — успех; 1 — ошибка Алисы или нет ответа за `-t`; 2 — ошибка аргументов/соединения.

## Как это работает
- Порт aliced берётся из `quasar.cfg` (секция `"aliced"`, ключ `"port"`; на Mini 3 Pro — 9875).
- IPC quasar: TCP 127.0.0.1, кадр = `int32 LE длина` + `quasar.proto.QuasarMessage`.
- **В новых прошивках** QuasarMessage передаётся «конвертом»: поле `252` — байты вложенного
  сообщения, поле `253` — номер исходного поля QuasarMessage (210 = remoting, 3 = alice_state,
  207 = environment_message). Старый вид (`remoting = 210` напрямую) — опция `-L`.
- Отправляется `Remoting{remote_object_id="AliceCapability", alice_capability_method{START_REQUEST,
  vins_request{event_json={"text":..., "type":"text_input"}, event_source{Directive, Software, Text}}, events=true}}`
  — так же, как `KeyboardManager` (modules/keyboard_manager) через `AliceCapabilityProxy`.
- Ответ: `Remoting.alice_request_events_method` (STARTED / COMPLETED / ERROR) с нашим request_id.
- Конец речи (`-w`): по `alice_state.state` — сначала SPEAKING(2), потом другое состояние.
  Если речь не началась за 5 с после ответа — считаем, что озвучки не будет, и выходим.
- `voice_session=true` обязателен: без него ответ не озвучивается.
