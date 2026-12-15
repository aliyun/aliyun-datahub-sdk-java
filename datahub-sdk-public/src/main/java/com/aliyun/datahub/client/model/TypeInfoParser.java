package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.InvalidParameterException;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class TypeInfoParser {

    private TypeInfoParser() {
    }

    public static TypeInfo parse(String typeName) {
        if (StringUtils.isBlank(typeName)) {
            throw new InvalidParameterException("Invalid type [" + typeName + "]");
        }

        String typeStr = StringUtils.remove(typeName, ' ');
        ParseHelper helper = parseType(typeStr, 0);
        return generateTypeInfo(helper);
    }

    private static class ParseHelper {
        String name;
        FieldType type;
        List<ParseHelper> subTypes;
        int nextPos;

        ParseHelper() {
            subTypes = new ArrayList<>();
            nextPos = 0;
        }
    }

    private static ParseHelper parseType(String str, int start) {
        ParseHelper helper = new ParseHelper();
        int pos = findNextToken(str, start);
        if (pos < str.length() && str.charAt(pos) == ':') {
            helper.name = str.substring(start, pos).toLowerCase();
            start = ++pos;
            pos = findNextToken(str, start);
        }

        String typeStr = str.substring(start, pos).toUpperCase();
        helper.type = FieldType.valueOf(typeStr);

        if (pos < str.length() && str.charAt(pos) == '<') {
            ++pos;
            while (pos < str.length() && str.charAt(pos) != '>') {
                ParseHelper ph = parseType(str, pos);
                helper.subTypes.add(ph);
                pos = ph.nextPos;

                if (pos < str.length() && str.charAt(pos) == ',') {
                    ++pos;
                }
            }

            if (pos >= str.length() || str.charAt(pos) != '>') {
                throw new InvalidParameterException("Complex type must end with '>'");
            }
            ++pos;
        }

        helper.nextPos = pos;
        return helper;
    }

    private static TypeInfo generateTypeInfo(ParseHelper helper) {
        switch (helper.type) {
            case ARRAY: {
                if (helper.subTypes.size() != 1) {
                    throw new InvalidParameterException("Array can only contain one sub column");
                }

                return TypeInfoFactory.getArrayTypeInfo(generateTypeInfo(helper.subTypes.get(0)));
            }
            case MAP: {
                if (helper.subTypes.size() != 2) {
                    throw new InvalidParameterException("Map can only contain two sub columns");
                }

                if (helper.subTypes.get(0).type != FieldType.STRING) {
                    throw new InvalidParameterException("Map key type must be String");
                }

                return TypeInfoFactory.getMapTypeInfo(generateTypeInfo(helper.subTypes.get(1)));
            }
            case STRUCT: {
                if (helper.subTypes.isEmpty()) {
                    throw new InvalidParameterException("Struct must contain at least one sub column");
                }

                List<TypeInfo> types = new ArrayList<>();
                List<String> names = new ArrayList<>();
                for (ParseHelper ph : helper.subTypes) {
                    if (StringUtils.isBlank(ph.name)) {
                        throw new InvalidParameterException("Struct sub column must has name");
                    }

                    if (names.contains(ph.name)) {
                        throw new InvalidParameterException("Duplicate field name: " + ph.name);
                    }
                    names.add(ph.name);
                    types.add(generateTypeInfo(ph));
                }
                return TypeInfoFactory.getStructTypeInfo(names, types);
            }
            default:
                return TypeInfoFactory.getPrimitiveTypeInfo(helper.type);
        }
    }

    private static boolean isSplitter(char c) {
        return Character.isWhitespace(c) || (c == '<') || (c == '>') || (c == ',') || (c == ':');
    }

    private static int findNextToken(String str, int start) {
        if (start >= str.length()) {
            return str.length();
        }

        int pos = start;
        while (pos < str.length()) {
            if (isSplitter(str.charAt(pos))) {
                return pos;
            }
            ++pos;
        }
        return str.length();
    }
}
