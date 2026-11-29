# 센서 페이로드와 통신 규칙

기준: `CO_SHOW_PROJECT`의 `firmware/sensor_pico/main.py`. 2026-11-29 소스 검토이며 하드웨어 재측정 기록은 아닙니다.

## 현재 송신 형식

아래 숫자는 **형식 설명용 가상 값**이며 실측 데이터가 아닙니다.

```json
{"pm":{"pm1.0":8,"pm2.5":12,"pm10":15},"dht22":{"temperature":24.5,"humidity":45.0},"sound":{"noise_level":12000}}
```

| 필드 | 의미·단위 | 소스 |
|---|---|---|
| `pm.pm1.0`, `pm.pm2.5`, `pm.pm10` | 입자 농도, µg/m³ | `firmware/sensor_pico/air.py` |
| `dht22.temperature` | 온도, °C | `firmware/sensor_pico/dht22_sensor.py` |
| `dht22.humidity` | 상대습도, %RH | 같은 모듈 |
| `sound.noise_level` | `ADC.read_u16()` 원시 값 0~65535, dB 아님 | `firmware/sensor_pico/sound_sensor.py` |

- UART0: GP0(TX)·GP1(RX), 9600 baud, 8N1. JSON 뒤 개행을 붙입니다.
- UART와 MQTT가 모두 초기화되면 양쪽에 동일한 JSON을 보냅니다. 중복 수신 처리나 자동 경로 전환이 검증됐다는 뜻은 아닙니다.
- 루프 끝에 5초 대기가 있습니다. 센서 읽기와 통신 시간도 포함되므로 정확한 5초 고정 주기가 아닙니다.
- 초기화/읽기에 실패한 센서 필드는 생략될 수 있습니다. 수집 값이 전혀 없으면 송신하지 않습니다. 누락을 정상 값 0으로 취급하지 않아야 합니다.
- 현재 송신 JSON에는 `ts`, `device_id`, 시퀀스 번호가 없습니다. 수신기의 선택적 필드와 구분해야 합니다.

## IR와 음성 활성화 경로

`src/test/pico/main.py`는 기존 IR 수집 경로이며 `ir.status`를 추가합니다. 드라이버는 GP17의 디지털 입력을 사용해 `Object Detected` 또는 `Clear`를 반환합니다. 현재 메인 센서 펌웨어는 IR 모듈을 호출하지 않습니다.

`src/networks/uart/uart_receiver.py`는 IR 상태를 정규화해 `pir` 필드로 제공합니다. 이 필드명이 실제 센서의 PIR 방식이나 모델을 증명하지는 않습니다. `src/modules/carecall/activation.py`에는 센서 이벤트를 이용한 대화 활성화 로직이 있습니다. 메인 펌웨어에 IR 수집을 연결하고 전체 흐름을 실물로 검증하는 작업은 별도입니다.

## 확인된 통합 보완점

현재 UART 수신기의 PM1 별칭은 `pm1`, `pm1_0`, `pm_1_0`이고, 송신 키 `pm1.0`은 포함하지 않습니다. 따라서 원본 JSON에 값이 있어도 정규화 결과의 `pm1`이 누락될 수 있습니다. 이번 문서 정리에서는 런타임 코드를 변경하지 않았습니다.

추후 수정 시에는 송신 샘플을 이용한 파서 시험 → Pi/Pico UART 실측 → MQTT/Kafka 전달 → CareCall 활성화 순으로 검증하고, 사용한 펌웨어 경로와 커밋을 함께 기록해야 합니다.
