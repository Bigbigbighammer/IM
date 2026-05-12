-- IM Database Schema

CREATE DATABASE IF NOT EXISTS im;
USE im;

-- User table
CREATE TABLE IF NOT EXISTS t_user (
    id          VARCHAR(64) PRIMARY KEY,
    username    VARCHAR(64) NOT NULL UNIQUE,
    password    VARCHAR(256) NOT NULL,
    nickname    VARCHAR(64),
    avatar      VARCHAR(256),
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Conversation table
CREATE TABLE IF NOT EXISTS t_conversation (
    id          VARCHAR(64) PRIMARY KEY,
    type        TINYINT NOT NULL COMMENT '1:private 2:group',
    group_id    VARCHAR(64) COMMENT 'group_id when type=2',
    max_seq     BIGINT NOT NULL DEFAULT 0,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_group (group_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Conversation member table
CREATE TABLE IF NOT EXISTS t_conversation_member (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    conv_id     VARCHAR(64) NOT NULL,
    user_id     VARCHAR(64) NOT NULL,
    read_seq    BIGINT NOT NULL DEFAULT 0 COMMENT 'last read seq for unread count',
    join_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE INDEX uk_conv_user (conv_id, user_id),
    INDEX idx_user (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Message table
CREATE TABLE IF NOT EXISTS t_message (
    id          BIGINT PRIMARY KEY COMMENT 'snowflake ID',
    conv_id     VARCHAR(64) NOT NULL,
    seq         BIGINT NOT NULL COMMENT 'sequence number within conversation',
    sender_id   VARCHAR(64) NOT NULL,
    msg_type    TINYINT NOT NULL COMMENT '1:text 2:image 3:system',
    content     TEXT,
    client_id   VARCHAR(64) COMMENT 'client-side message ID for dedup',
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_conv_seq (conv_id, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Group table
CREATE TABLE IF NOT EXISTS t_group (
    id          VARCHAR(64) PRIMARY KEY,
    name        VARCHAR(128) NOT NULL,
    owner_id    VARCHAR(64) NOT NULL,
    max_members INT NOT NULL DEFAULT 500,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Group member table
CREATE TABLE IF NOT EXISTS t_group_member (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    group_id    VARCHAR(64) NOT NULL,
    user_id     VARCHAR(64) NOT NULL,
    role        TINYINT NOT NULL DEFAULT 0 COMMENT '0:member 1:admin 2:owner',
    join_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE INDEX uk_group_user (group_id, user_id),
    INDEX idx_user (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
