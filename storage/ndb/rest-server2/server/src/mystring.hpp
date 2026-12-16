/*
 * Copyright (C) 2023, 2024 Hopsworks AB
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_MYSTRING_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_MYSTRING_HPP_

#include <string>
/*!
    @brief calculates the extra space to escape a JSON string
    @param[in] s  the string to escape
    @return the number of characters required to escape string @a s
    @complexity Linear in the length of string @a s.
    */
std::size_t extra_space(const std::string &s) noexcept;

/*
 * Writes the JSON string text of byte c to out, which must have room for 6
 * bytes: c itself, a two-character escape (\" \\ \b \f \n \r \t), or \u00XX
 * for any other byte below 0x20. Returns the number of bytes written.
 */
std::size_t escape_char(char c, char *out) noexcept;

std::string escape_string(const std::string &s) noexcept;

/*
 * Decodes the JSON escapes in s, the text between the quotes of a JSON
 * string, into out. A \uXXXX escape, or a UTF-16 surrogate pair written as
 * two of them, becomes the UTF-8 encoding of its code point. Returns false,
 * leaving out unspecified, for a \u escape without 4 hex digits or with an
 * unpaired surrogate. Any other escaped character stands for itself.
 */
bool unescape_string(const std::string &s, std::string &out) noexcept;

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_MYSTRING_HPP_
