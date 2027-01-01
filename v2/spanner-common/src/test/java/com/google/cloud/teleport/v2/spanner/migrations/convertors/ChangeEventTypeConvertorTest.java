/*
 * Copyright (C) 2018 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.google.cloud.teleport.v2.spanner.migrations.convertors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.teleport.v2.spanner.migrations.exceptions.ChangeEventConvertorException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import org.json.JSONObject;
import org.junit.Test;

/** Unit tests for ChangeEventTypeConvertor class. */
public final class ChangeEventTypeConvertorTest {

  public static JsonNode getJsonNode(String json) {
    try {
      ObjectMapper mapper = new ObjectMapper();
      mapper.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
      return mapper.readTree(json);
    } catch (IOException e) {
      // No action. Return null.
    }
    return null;
  }

  /*
   * Tests for boolean conversion.
   */
  @Test
  public void canConvertToBoolean() throws Exception {

    // Change Event with all valid forms of boolean values.
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("bool_field1", "true");
    changeEvent.put("bool_field2", "True");
    changeEvent.put("bool_field3", "TRUE");
    changeEvent.put("bool_field4", "TrUe");
    changeEvent.put("bool_field5", true);
    changeEvent.put("bool_field6", "false");
    changeEvent.put("bool_field7", "False");
    changeEvent.put("bool_field8", "FALSE");
    changeEvent.put("bool_field9", "fAlSE");
    changeEvent.put("bool_field10", false);
    changeEvent.put("bool_field11", 1); // True
    changeEvent.put("bool_field12", 0); // False
    changeEvent.put("bool_field13", "y"); // Interpreted as true
    changeEvent.put("bool_field14", "n"); // False
    changeEvent.put("bool_field15", "0"); // False
    changeEvent.put("bool_field16", " on "); // Interpreted as true
    changeEvent.put("bool_field17", new BigDecimal("0.0")); // False
    changeEvent.put("bool_field18", JSONObject.NULL);
    changeEvent.put("bool_field19", "1.0"); // Numeric text, e.g. Oracle NUMBER. True

    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field1", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field2", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field3", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field4", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field5", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field6", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field7", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field8", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field9", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field10", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field11", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field12", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field13", /* requiredField= */ true),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field14", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field15", /* requiredField= */ true),
        new Boolean(false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field16", /* requiredField= */ false),
        new Boolean(true));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field17", /* requiredField= */ false),
        new Boolean(false));
    assertNull(ChangeEventTypeConvertor.toBoolean(ce, "bool_field18", /* requiredField= */ false));
    assertNull(
        ChangeEventTypeConvertor.toBoolean(
            ce, "bool_field18", /* requiredField= */ true)); // Spanner supports NULL primary key
    assertNull(ChangeEventTypeConvertor.toBoolean(ce, "non_existent", /* requiredField= */ false));
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field19", /* requiredField= */ true),
        new Boolean(true));
  }

  @Test
  public void cannotConvertNonBooleanValuesToBoolean() {
    // Values that are neither 0/1 nor a boolean word must not be silently mapped to true/false.
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", 2);
    changeEvent.put("field2", 10);
    changeEvent.put("field3", -1);
    changeEvent.put("field4", "2");
    changeEvent.put("field5", "maybe");
    changeEvent.put("field6", "");
    changeEvent.put("field7", "Trueee");
    changeEvent.put("field8", 12145213.2233);
    changeEvent.put("field9", new BigInteger("99999999999999999999"));
    JsonNode ce = getJsonNode(changeEvent.toString());

    for (int i = 1; i <= 9; i++) {
      String key = "field" + i;
      assertThrows(
          key,
          ChangeEventConvertorException.class,
          () -> ChangeEventTypeConvertor.toBoolean(ce, key, /* requiredField= */ true));
    }
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToBoolean() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toBoolean(ce, "bool_field1", /* requiredField= */ true),
        new Boolean(false));
  }

  /*
   * Tests for long conversion.
   */
  @Test
  public void canConvertToLong() throws Exception {

    // Change Event with all valid forms of long values
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", 123456789);
    changeEvent.put("field2", -123456789);
    changeEvent.put("field3", 123456.789);
    changeEvent.put("field4", -123456.789);
    changeEvent.put("field5", "3123556554908346902");
    changeEvent.put("field6", "-3123556554908346902");
    changeEvent.put("field7", true); // Interpreted as 1
    changeEvent.put("field8", false); // Interpreted as 0
    changeEvent.put("field9", JSONObject.NULL);

    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field1", /* requiredField= */ true),
        new Long(123456789));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field2", /* requiredField= */ true),
        new Long(-123456789));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field3", /* requiredField= */ true), new Long(123456));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field4", /* requiredField= */ true),
        new Long(-123456));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field5", /* requiredField= */ true),
        new Long("3123556554908346902"));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field6", /* requiredField= */ true),
        new Long("-3123556554908346902"));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field7", /* requiredField= */ true), new Long(1));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field8", /* requiredField= */ true), new Long(0));
    assertNull(ChangeEventTypeConvertor.toLong(ce, "field9", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toLong(ce, "field9", /* requiredField= */ true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertFloatingPointWithoutLossOfPrecision() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    ChangeEventTypeConvertor.toLong(ce, "field1", /* requiredField= */ true);
  }

  @Test
  public void cannotConvertIntegerOutsideInt64RangeToLong() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", new BigInteger("99999999999999999999"));
    changeEvent.put("field2", new BigInteger("-99999999999999999999"));
    changeEvent.put("field3", new BigInteger("9223372036854775808")); // 2^63
    changeEvent.put("field4", new BigDecimal("1E+20"));
    changeEvent.put("field5", 9223372036854775807L); // 2^63 - 1
    changeEvent.put("field6", -9223372036854775808L); // -2^63
    JsonNode ce = getJsonNode(changeEvent.toString());

    for (int i = 1; i <= 4; i++) {
      String key = "field" + i;
      assertThrows(
          key,
          ChangeEventConvertorException.class,
          () -> ChangeEventTypeConvertor.toLong(ce, key, /* requiredField= */ true));
    }
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field5", /* requiredField= */ true),
        Long.valueOf(Long.MAX_VALUE));
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field6", /* requiredField= */ true),
        Long.valueOf(Long.MIN_VALUE));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToLong() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field1", /* requiredField= */ true), new Long(123457));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToLong() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toLong(ce, "field1", /* requiredField= */ true), new Long(123457));
  }

  /*
   * Tests for float conversion.
   */
  @Test
  public void canConvertToFloat() throws Exception {

    // Change Event with all valid forms of float values
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", Float.MAX_VALUE);
    changeEvent.put("field2", -Float.MAX_VALUE);
    changeEvent.put("field3", Float.MIN_VALUE);
    changeEvent.put("field4", -Float.MIN_VALUE);
    changeEvent.put("field5", "123456789");
    changeEvent.put("field6", "-123456789");
    changeEvent.put("field7", "123456.789");
    changeEvent.put("field8", "-123456.789");
    changeEvent.put("field9", 123456789.012345678912f);
    changeEvent.put("field10", true);
    changeEvent.put("field11", false);
    changeEvent.put("field12", JSONObject.NULL);
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field1", /* requiredField= */ true),
        new Float(Float.MAX_VALUE));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field2", /* requiredField= */ true),
        new Float(-Float.MAX_VALUE));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field3", /* requiredField= */ true),
        new Float(Float.MIN_VALUE));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field4", /* requiredField= */ true),
        new Float(-Float.MIN_VALUE));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field5", /* requiredField= */ true),
        new Float(123456789));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field6", /* requiredField= */ true),
        new Float(-123456789));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field7", /* requiredField= */ true),
        new Float(123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field8", /* requiredField= */ true),
        new Float(-123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field9", /* requiredField= */ true),
        new Float(123456789.012345678912));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field10", /* requiredField= */ true), new Float(1));
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field11", /* requiredField= */ true), new Float(0));
    assertNull(ChangeEventTypeConvertor.toFloat(ce, "field12", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toFloat(ce, "field12", /* requiredField= */ true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToFloat() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toFloat(ce, "field1", /* requiredField= */ true),
        new Long(123457));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToFloat() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    ChangeEventTypeConvertor.toFloat(ce, "field1", /* requiredField= */ true);
  }

  /*
   * Tests for double conversion.
   */
  @Test
  public void canConvertToDouble() throws Exception {

    // Change Event with all valid forms of double values
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", 123456789);
    changeEvent.put("field2", -123456789);
    changeEvent.put("field3", 123456.789);
    changeEvent.put("field4", -123456.789);
    changeEvent.put("field5", "123456789");
    changeEvent.put("field6", "-123456789");
    changeEvent.put("field7", "123456.789");
    changeEvent.put("field8", "-123456.789");
    changeEvent.put("field9", 123456789.012345678912);
    changeEvent.put("field10", true);
    changeEvent.put("field11", false);
    changeEvent.put("field12", JSONObject.NULL);
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field1", /* requiredField= */ true),
        new Double(123456789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field2", /* requiredField= */ true),
        new Double(-123456789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field3", /* requiredField= */ true),
        new Double(123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field4", /* requiredField= */ true),
        new Double(-123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field5", /* requiredField= */ true),
        new Double(123456789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field6", /* requiredField= */ true),
        new Double(-123456789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field7", /* requiredField= */ true),
        new Double(123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field8", /* requiredField= */ true),
        new Double(-123456.789));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field9", /* requiredField= */ true),
        new Double(123456789.012345678912));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field10", /* requiredField= */ true), new Double(1));
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field11", /* requiredField= */ true), new Double(0));
    assertNull(ChangeEventTypeConvertor.toDouble(ce, "field12", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toDouble(ce, "field12", /* requiredField= */ true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToDouble() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field1", /* requiredField= */ true),
        new Long(123457));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToDouble() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDouble(ce, "field1", /* requiredField= */ true),
        new Long(123457));
  }

  /*
   * Tests for string conversion.  This functions also checks whether long numbers or decimals
   * encoded as JSON strings are numbers can be converted to string.
   */
  @Test
  public void canConvertToString() throws Exception {
    String jsonChangeEvent =
        "{ "
            + "\"field1\" : \";asidjf987asd\","
            + "\"field2\" : \"\","
            + "\"field3\" : 123456789012345678901234567890.0123456789,"
            + "\"field4\" : \"123456789012345678901234567890.0123456789\","
            + "\"field5\" : 123456789012345678901234567890123456789012345678901234567890,"
            + "\"field6\" : \"123456789012345678901234567890123456789012345678901234567890\","
            + "\"field7\" : true,"
            + "\"field13\": null"
            + " }";

    JsonNode ce = getJsonNode(jsonChangeEvent);

    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field1", /* requiredField= */ true),
        new String(";asidjf987asd"));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field2", /* requiredField= */ true), new String(""));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field3", /* requiredField= */ true),
        new String("123456789012345678901234567890.0123456789"));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field4", /* requiredField= */ true),
        new String("123456789012345678901234567890.0123456789"));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field5", /* requiredField= */ true),
        new String("123456789012345678901234567890123456789012345678901234567890"));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field6", /* requiredField= */ true),
        new String("123456789012345678901234567890123456789012345678901234567890"));
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field7", /* requiredField= */ true),
        new String("true"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToString() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toString(ce, "field1", /* requiredField= */ true), new String(""));
  }

  /*
   * Tests for numeric string conversion. Tests json with large numbers and decimals encoded as
   * JSON strings and numbers.
   */
  @Test
  public void canConvertToNumericBigDecimal() throws Exception {
    String jsonChangeEvent =
        "{ \"field1\" : 123456789.0123456789,\"field2\" : -123456789.0123456789,\"field3\" :"
            + " \"-123456789.0123456789\",\"field4\" : 9223372036854775807,\"field5\" :"
            + " \"9223372036854775807\",\"field6\" :"
            + " \"123345678903456545422346373223.903495832\",\"field7\" :"
            + " 123345678903456545422346373223.903495832,\"field8\" :"
            + " 1233456789034565454223463732234502384848374579495483732758539938558,\"field9\" :"
            + " \"1233456789034565454223463732234502384848374579495483732758539938558\",\"field10\""
            + " : \"1.2334567890345654542E10\",\"field11\" :"
            + " 123345.678903456545422346373223903495832,\"field12\" :"
            + " \"123345.678903456545422346373223903495832\", \"field13\": null }";
    JsonNode ce = getJsonNode(jsonChangeEvent);

    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field1", /* requiredField= */ true)
            .toString(),
        new String("123456789.012345679"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field2", /* requiredField= */ true)
            .toString(),
        new String("-123456789.012345679"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field3", /* requiredField= */ true)
            .toString(),
        new String("-123456789.012345679"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field4", /* requiredField= */ true)
            .toString(),
        new String("9223372036854775807.000000000"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field5", /* requiredField= */ true)
            .toString(),
        new String("9223372036854775807.000000000"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field6", /* requiredField= */ true)
            .toString(),
        new String("123345678903456545422346373223.903495832"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field7", /* requiredField= */ true)
            .toString(),
        new String("123345678903456545422346373223.903495832"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field8", /* requiredField= */ true)
            .toString(),
        new String(
            "1233456789034565454223463732234502384848374579495483732758539938558.000000000"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field9", /* requiredField= */ true)
            .toString(),
        new String(
            "1233456789034565454223463732234502384848374579495483732758539938558.000000000"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field10", /* requiredField= */ true)
            .toString(),
        new String("12334567890.345654542"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field11", /* requiredField= */ true)
            .toString(),
        new String("123345.678903457"));
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field12", /* requiredField= */ true)
            .toString(),
        new String("123345.678903457"));
    assertNull(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field13", /* requiredField= */ false));
    assertNull(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field13", /* requiredField= */ true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToNumeric() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field1", /* requiredField= */ true)
            .toString(),
        new Long(123457));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertBooleanToNumeric() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", true);
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field1", /* requiredField= */ true)
            .toString(),
        new Long(123457));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToNumeric() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toNumericBigDecimal(ce, "field1", /* requiredField= */ true),
        new Long(123457));
  }

  /*
   * Tests for bytearray conversion
   */
  @Test
  public void canConvertToByteArray() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "68656c6c6f20686f772061722065796f75");
    changeEvent.put("field2", "");
    changeEvent.put("field3", 123456789);
    changeEvent.put("field4", true);
    changeEvent.put("field5", JSONObject.NULL);
    // Tests for bit columns
    changeEvent.put("field6", 9223372036854775807L); // Long 2^63 - 1
    changeEvent.put("field7", -9223372036854775808L); // Long -2^63
    changeEvent.put("field8", new BigInteger("123345678903456545422346373223")); // BigInt 2^63 + 1
    changeEvent.put(
        "field9", new BigInteger("-123345678903456545422346373223")); // BigInt -2^63 - 1
    changeEvent.put("field10", 255); // Integer 2^8 - 1
    changeEvent.put("field11", -256); // Integer -2^8
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field1", /* requiredField= */ true),
        ByteArray.copyFrom(
            new byte[] {
              104, 101, 108, 108, 111, 32, 104, 111, 119, 32, 97, 114, 32, 101, 121, 111, 117
            }));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field2", /* requiredField= */ true),
        ByteArray.copyFrom(""));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field3", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {7, 91, -51, 21}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field4", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {-17, -2}));
    assertNull(ChangeEventTypeConvertor.toByteArray(ce, "field5", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toByteArray(ce, "field5", /* requiredField= */ true));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field6", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {127, -1, -1, -1, -1, -1, -1, -1}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field7", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {-128, 0, 0, 0, 0, 0, 0, 0}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field8", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {1, -114, -115, 39, 123, -80, -4, 112, -27, 9, 69, 72, 103}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field9", /* requiredField= */ true),
        ByteArray.copyFrom(
            new byte[] {-2, 113, 114, -40, -124, 79, 3, -113, 26, -10, -70, -73, -103}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field10", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {0, -1}));
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field11", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {-1, 0}));
  }

  @Test
  public void canConvertToByteArrayPostgresqlBase64() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("_metadata_source_type", "postgresql");
    // Base64 encoding of byte array: { (byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef }
    changeEvent.put("field1", "3q2+7w==");

    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field1", /* requiredField= */ true),
        ByteArray.copyFrom(new byte[] {(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef}));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToByteArray() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toByteArray(ce, "field1", /* requiredField= */ true),
        new byte[] {-17, -2});
  }

  /*
   * Tests for Timestamp conversion
   */
  @Test
  public void canConvertToTimestamp() throws Exception {
    // Change events with all valid timestamps
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "2020-12-30T12:12:12Z");
    changeEvent.put("field2", "2020-12-30T12:12:12.1Z");
    changeEvent.put("field3", "2020-12-30T12:12:12.123Z");
    changeEvent.put("field4", "2020-12-30T12:12:12");
    changeEvent.put("field5", "2020-12-30T12:12:12.1");
    changeEvent.put("field6", "2020-12-30T12:12:12.12345");
    changeEvent.put("field7", "2023-12-22T15:26:01.769602");
    changeEvent.put("field8", JSONObject.NULL);
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field2", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12.1Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field3", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12.123Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field4", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field5", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12.1Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field6", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12.12345Z"));
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field7", /* requiredField= */ true),
        Timestamp.parseTimestamp("2023-12-22T15:26:01.769602"));
    assertNull(ChangeEventTypeConvertor.toTimestamp(ce, "field8", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toTimestamp(ce, "field8", /* requiredField= */ true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToTimestamp() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12.123Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertDateToTimestamp() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "2020-12-30");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T00:00:00Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToTimestamp() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertLongToTimestamp() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", 1234523342);
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertBooleanToTimestamp() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", true);
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toTimestamp(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  /*
   * Tests for Date conversion
   */
  @Test
  public void canConvertToDate() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "2020-12-30T00:00:00Z");
    changeEvent.put("field2", "2020-12-30");
    changeEvent.put("field3", "2020-12-30T12:12:12Z");
    changeEvent.put("field4", "2020-12-30T00:00:00");
    changeEvent.put("field5", "2020-12-30T12:12:12");
    changeEvent.put("field6", JSONObject.NULL);
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field1", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field2", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field3", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field4", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field5", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
    assertNull(ChangeEventTypeConvertor.toDate(ce, "field6", /* requiredField= */ false));
    assertNull(ChangeEventTypeConvertor.toDate(ce, "field6", /* requiredField= */ true));

    // Proleptic Gregorian pre-1582 boundaries and the 1582-10-05..1582-10-14 Gregorian cutover gap.
    JSONObject pre1582Event = new JSONObject();
    pre1582Event.put("min", "0001-01-01");
    pre1582Event.put("before_cutover", "1582-10-04");
    pre1582Event.put("cutover_start", "1582-10-05");
    pre1582Event.put("cutover_mid", "1582-10-10");
    pre1582Event.put("cutover_end", "1582-10-14");
    pre1582Event.put("after_cutover", "1582-10-15");
    pre1582Event.put("cutover_ts", "1582-10-10T12:30:00Z");
    pre1582Event.put("max", "9999-12-31");
    JsonNode pre1582Ce = getJsonNode(pre1582Event.toString());
    assertEquals(
        Date.parseDate("0001-01-01"), ChangeEventTypeConvertor.toDate(pre1582Ce, "min", true));
    assertEquals(
        Date.parseDate("1582-10-04"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "before_cutover", true));
    assertEquals(
        Date.parseDate("1582-10-05"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "cutover_start", true));
    assertEquals(
        Date.parseDate("1582-10-10"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "cutover_mid", true));
    assertEquals(
        Date.parseDate("1582-10-14"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "cutover_end", true));
    assertEquals(
        Date.parseDate("1582-10-15"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "after_cutover", true));
    assertEquals(
        Date.parseDate("1582-10-10"),
        ChangeEventTypeConvertor.toDate(pre1582Ce, "cutover_ts", true));
    assertEquals(
        Date.parseDate("9999-12-31"), ChangeEventTypeConvertor.toDate(pre1582Ce, "max", true));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertRandomStringToDate() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", "asd123456.789");
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertLongToDate() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", 123456789);
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertBooleanToDate() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("field1", true);
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field1", /* requiredField= */ true),
        Timestamp.parseTimestamp("2020-12-30T12:12:12Z"));
  }

  @Test(expected = ChangeEventConvertorException.class)
  public void cannotConvertNonExistentRequiredFieldToDate() throws Exception {
    JSONObject changeEvent = new JSONObject();
    JsonNode ce = getJsonNode(changeEvent.toString());
    assertEquals(
        ChangeEventTypeConvertor.toDate(ce, "field1", /* requiredField= */ true),
        Date.parseDate("2020-12-30"));
  }

  @Test
  public void canConvertNullStrings() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("long_field", "NULL");
    changeEvent.put("double_field", "null");
    changeEvent.put("float_field", "Null");
    changeEvent.put("numeric_field", "NULL");
    changeEvent.put("boolean_field", "NULL");
    changeEvent.put("byte_field", "NULL");
    changeEvent.put("timestamp_field", "NULL");
    changeEvent.put("date_field", "NULL");
    changeEvent.put("string_field", "NULL"); // this should not be converted to null

    JsonNode ce = getJsonNode(changeEvent.toString());

    assertNull(ChangeEventTypeConvertor.toLong(ce, "long_field", true));
    assertNull(ChangeEventTypeConvertor.toDouble(ce, "double_field", true));
    assertNull(ChangeEventTypeConvertor.toFloat(ce, "float_field", true));
    assertNull(ChangeEventTypeConvertor.toNumericBigDecimal(ce, "numeric_field", true));
    assertNull(ChangeEventTypeConvertor.toBoolean(ce, "boolean_field", true));
    assertNull(ChangeEventTypeConvertor.toByteArray(ce, "byte_field", true));
    assertNull(ChangeEventTypeConvertor.toTimestamp(ce, "timestamp_field", true));
    assertNull(ChangeEventTypeConvertor.toDate(ce, "date_field", true));
    assertEquals("NULL", ChangeEventTypeConvertor.toString(ce, "string_field", true));
  }

  @Test
  public void canConvertToValue() throws Exception {
    JSONObject changeEvent = new JSONObject();
    changeEvent.put("uuid_field", "550e8400-e29b-41d4-a716-446655440000");
    changeEvent.put("pg_uuid_field", "123e4567-e89b-12d3-a456-426614174000");
    JsonNode ce = getJsonNode(changeEvent.toString());

    assertEquals(
        com.google.cloud.spanner.Value.string("550e8400-e29b-41d4-a716-446655440000"),
        ChangeEventTypeConvertor.toValue(
            ce, com.google.cloud.teleport.v2.spanner.type.Type.uuid(), "uuid_field", true));

    assertEquals(
        com.google.cloud.spanner.Value.string("123e4567-e89b-12d3-a456-426614174000"),
        ChangeEventTypeConvertor.toValue(
            ce, com.google.cloud.teleport.v2.spanner.type.Type.pgUuid(), "pg_uuid_field", true));
  }

  @Test
  public void canConvertToPgNumeric() throws Exception {
    String json =
        "{"
            + "\"big_pos\": 99999999999999999999999999999999999999,"
            + "\"big_neg\": -99999999999999999999999999999999999999,"
            + "\"high_scale\": \"0.123456789012345\","
            + "\"sci_notation\": \"-9.9999999999999999999999999999999999999E37\","
            + "\"zero\": 0,"
            + "\"nan_val\": \"NaN\","
            + "\"null_val\": null,"
            + "\"null_str\": \"NULL\""
            + "}";
    JsonNode ce = getJsonNode(json);
    com.google.cloud.teleport.v2.spanner.type.Type pgNumericType =
        com.google.cloud.teleport.v2.spanner.type.Type.pgNumeric();

    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("99999999999999999999999999999999999999"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "big_pos", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("-99999999999999999999999999999999999999"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "big_neg", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("0.123456789012345"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "high_scale", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("-99999999999999999999999999999999999999"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "sci_notation", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("0"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "zero", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric("NaN"),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "nan_val", true));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric(null),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "null_val", false));
    assertEquals(
        com.google.cloud.spanner.Value.pgNumeric(null),
        ChangeEventTypeConvertor.toValue(ce, pgNumericType, "null_str", false));
  }

  @Test
  public void cannotConvertInvalidStringToPgNumeric() {
    JsonNode ce = getJsonNode("{\"bad_num\": \"asd123\"}");
    ChangeEventConvertorException ex =
        assertThrows(
            ChangeEventConvertorException.class,
            () -> ChangeEventTypeConvertor.toPgNumeric(ce, "bad_num", true));
    assertEquals("Unable to convert field bad_num to PG Numeric", ex.getMessage());
    assertFalse(ex.getMessage().contains("asd123"));
  }

  @Test
  public void cannotConvertOutOfBoundsExponentToPgNumeric() throws Exception {
    String[] outOfBoundsValues = {
      "1E999999999", "1E-999999999", "0E999999999", "1E131072", "1E-16384"
    };
    for (String val : outOfBoundsValues) {
      JsonNode ce = getJsonNode("{\"num\": \"" + val + "\"}");
      assertThrows(
          "Expected ChangeEventConvertorException for " + val,
          ChangeEventConvertorException.class,
          () -> ChangeEventTypeConvertor.toPgNumeric(ce, "num", true));
    }

    // Exact Spanner PG numeric boundaries are accepted
    JsonNode maxWhole = getJsonNode("{\"num\": \"1E131071\"}");
    assertEquals(131_072, ChangeEventTypeConvertor.toPgNumeric(maxWhole, "num", true).length());

    JsonNode maxScale = getJsonNode("{\"num\": \"1E-16383\"}");
    assertEquals(16_385, ChangeEventTypeConvertor.toPgNumeric(maxScale, "num", true).length());
  }
}
