# CareTree / DeepTree — 센서 기반 케어 디바이스

Raspberry Pi와 Raspberry Pi Pico WH 기반의 IoT 케어 시스템입니다. 센서 데이터 수집, Thermal rPPG 생체신호 추정 실험, CareCall 음성 인터랙션, 감정 기반 Display/LED 피드백을 하나의 엣지 시스템으로 통합했습니다.

DeepCare 서비스의 디바이스 프로젝트입니다. CareTree와 DeepTree는 이 디바이스를 가리키는 명칭이며, 공개 코드는 `CO_SHOW_PROJECT` 브랜치 기준입니다.

## Prototype

<img src="docs/assets/prototype_packaged_view.jpg" alt="DeepTree packaged prototype" width="420">

## Project Overview

- **목적**: 돌봄 환경에서 사용자 상태와 주변 환경을 수집하고, 음성 대화와 시각 피드백을 제공하는 엣지 케어 시스템 구현
- **핵심 기능**: 센서 데이터 수집, 비접촉 생체신호 추정 실험, CareCall 음성 인터랙션, 감정/상태 기반 화면 및 LED 제어
- **주요 하드웨어**: Raspberry Pi 5, Raspberry Pi Pico WH, Thermal Camera, IR Sensor (브랜치별 수집 경로는 아래 참조), Air Sensor, Temperature/Humidity Sensor, Sound Sensor, Display, LED Module
- **주요 통신 방식**: MQTT, Kafka, UART
- **펌웨어 구성**: 센서 수집 Pico WH, 스마트 조명/LED 제어 Pico W

## Architecture

![DeepTree hardware architecture](docs/assets/hardware_architecture.png)

상세 하드웨어 구성과 데이터 흐름은 [Hardware Overview](docs/HARDWARE_OVERVIEW.md) 문서에서 확인할 수 있습니다.

## My Contribution — 이태식

- Raspberry Pi/Pico, 센서 및 주변장치의 배치·배선과 디바이스 통합
- 센서 수집 펌웨어 및 UART/MQTT 연동, 모듈 간 데이터 흐름 점검
- 화분형 패키징과 본체/전자장치부 분리 구조를 통한 조립·접근성 개선
- 팀의 음성·AI·서버 기능과 디바이스 연결 및 시제품 통합

CareCall, AI 모델, 서버 등은 팀 프로젝트의 구성 요소입니다. 저장소에 포함된 전체 알고리즘을 개인 단독 개발한 것으로 표시하지 않습니다.

## Tech Stack

- **Language**: Python
- **Edge Device**: Raspberry Pi 5, Raspberry Pi Pico WH
- **Messaging**: MQTT, Kafka, UART
- **AI/Signal Processing**: STT/TTS, Thermal rPPG, emotion/state decision logic
- **Display/Feedback**: Sensor dashboard, emotion video display, LED module

## Repository Structure

```text
src/
  modules/
    carecall/   # CareCall voice interaction
    rppg/       # Thermal rPPG and color therapy integration
    display/    # Sensor and emotion display
  networks/     # Kafka, MQTT, UART communication
  test/         # Sensor, connector, and pipeline tests
firmware/
  sensor_pico/    # Pico W sensor collection firmware
  lighting_pico/  # Pico W NeoPixel lighting firmware
docs/
  HARDWARE_OVERVIEW.md
  assets/
```

## Data Flow

![DeepTree hardware data flow](docs/assets/hardware_data_flow.png)

센서 데이터는 Pico WH에서 수집되어 초기화에 성공한 UART와 MQTT 각각으로 같은 JSON을 전송합니다. 자동 경로 전환을 보장하는 이중화 구조는 아닙니다. Raspberry Pi 내부에서는 Kafka 기반 파이프라인을 통해 센서 이벤트, 생체신호 분석 결과, CareCall 상태, Display/LED 피드백이 연결됩니다.

## Notes

이 프로젝트는 단일 기능 구현보다 여러 하드웨어와 소프트웨어 모듈을 하나의 엣지 케어 시스템으로 통합하는 데 초점을 둔 프로젝트입니다.

## 현재 브랜치에서 확인할 부분

| 항목 | 코드 기준 |
|---|---|
| 메인 센서 펌웨어 | `firmware/sensor_pico/main.py`: PM·온습도·소음 수집 |
| 적외선 수집 | `src/test/pico/main.py`의 기존 코드에 포함. 현재 메인 펌웨어에는 연결되어 있지 않음 |
| 데이터 형식 | [센서 페이로드와 통신 규칙](docs/SENSOR_PAYLOAD.md) |
| 음성 활성화 | `src/modules/carecall/activation.py`: 센서 이벤트 기반 활성화 로직 |
| 검증 범위 | 소스·문서 대조. 이번 정리에서는 실제 센서, MQTT/Kafka, 전체 음성 흐름을 재실행하지 않음 |

Thermal rPPG와 색상 피드백은 시제품 연구 기능이며, 의료 측정 정확도나 치료 효과를 검증한 결과로 제시하지 않습니다. 아키텍처 그림은 전체 구성 개요이며, 실행 경로는 위 표와 실제 소스를 우선합니다.

## 시작하기

```bash
git clone --branch CO_SHOW_PROJECT --single-branch https://github.com/taesik-lee303/deeptree.git
cd deeptree
```

센서 보드는 `firmware/sensor_pico/`, LED 보드는 `firmware/lighting_pico/`를 확인합니다. 각 보드의 핀 연결과 로컬 설정을 준비해야 하며, PC에서 전체 하드웨어 구성이 자동 실행되는 데모는 아닙니다.

Pi에서 UART만 확인할 때는 가상환경에 `pyserial`을 설치하고, 직렬 포트 활성화·권한·배선·9600 baud를 확인한 뒤 실행합니다.

```bash
python3 src/networks/uart/uart_receiver.py --dev /dev/serial0 --baud 9600 --timeout 30
```

환경 설정 항목 예시는 [`src/.env.example`](src/.env.example)입니다. 모든 모듈이 이 파일을 자동으로 로드하는 것은 아니므로 각 실행 모듈의 설정 경로를 확인하세요. 실제 인증값은 로컬에만 둡니다.
