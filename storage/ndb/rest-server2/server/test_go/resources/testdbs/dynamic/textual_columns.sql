--
-- Copyright (C) 2023 Hopsworks AB
--
-- This program is free software; you can redistribute it and/or
-- modify it under the terms of the GNU General Public License
-- as published by the Free Software Foundation; either version 2
-- of the License, or (at your option) any later version.
--
-- This program is distributed in the hope that it will be useful,
-- but WITHOUT ANY WARRANTY; without even the implied warranty of
-- MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
-- GNU General Public License for more details.
--
-- You should have received a copy of the GNU General Public License
-- along with this program; if not, write to the Free Software
-- Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
-- USA.

-- Sed keywords DATABASE_NAME, COLUMN_TYPE, COLUMN_LENGTH
DROP DATABASE IF EXISTS DATABASE_NAME;

CREATE DATABASE DATABASE_NAME;

USE DATABASE_NAME;

-- blobs in PK is not supported by RonDB
CREATE TABLE table1(
    id0 COLUMN_TYPE (COLUMN_LENGTH),
    col0 COLUMN_TYPE (COLUMN_LENGTH),
    PRIMARY KEY(id0)
) ENGINE = ndbcluster;

INSERT INTO
    table1
VALUES
    ("1", "这是一个测验。 我不知道怎么读中文。");

INSERT INTO
    table1
VALUES
    ("2", 0x660066);

INSERT INTO
    table1
VALUES
    ("3", "a\nb");

INSERT INTO
    table1
VALUES
    ("这是一个测验", "12345");

-- some chars
INSERT INTO
    table1
VALUES
    (
        "4",
        "ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏÐÑÒÓÔÕÖØÙÚÛÜÝÞßàáâãäåæçèéêëìíîïð"
    );

INSERT INTO
    table1
set
    id0 = 5;

-- in mysql \f is replaced by f
INSERT INTO
    table1
VALUES
    ("6", '"\\\b\f\n\r\t$%_?');

-- testing quoted primary key
INSERT INTO
    table1
VALUES
    ('"7"', "abc");

-- empty value, which a CHAR column stores as spaces only
INSERT INTO
    table1
VALUES
    ("8", "");
