package com.aliyun.datahub.client.model;

import java.util.Objects;

public class Field {
    private String name;
    private TypeInfo typeInfo;
    private boolean allowNull;
    private String comment;

    public Field() {
    }

    public Field(String name, FieldType type) {
        this(name, TypeInfoFactory.getPrimitiveTypeInfo(type), true, "");
    }

    public Field(String name, FieldType type, boolean allowNull) {
        this(name, TypeInfoFactory.getPrimitiveTypeInfo(type), allowNull, "");
    }

    public Field(String name, FieldType type, String comment) {
        this(name, TypeInfoFactory.getPrimitiveTypeInfo(type), true, comment);
    }

    public Field(String name, FieldType type, boolean allowNull, String comment) {
        this(name, TypeInfoFactory.getPrimitiveTypeInfo(type), allowNull, comment);
    }

    public Field(String name, TypeInfo typeInfo) {
        this(name, typeInfo, true, "");
    }

    public Field(String name, TypeInfo typeInfo, boolean allowNull, String comment) {
        this.name = name;
        this.typeInfo = typeInfo;
        this.allowNull = allowNull;
        this.comment = comment;
    }

    public void setName(String name) {
        this.name = name;
    }

    @Deprecated
    public void setType(FieldType type) {
        this.typeInfo = TypeInfoFactory.getPrimitiveTypeInfo(type);
    }

    public void setAllowNull(boolean allowNull) {
        this.allowNull = allowNull;
    }

    public String getName() {
        return name;
    }

    public FieldType getType() {
        return typeInfo.getType();
    }

    public boolean isAllowNull() {
        return allowNull;
    }

    public String getComment() { return comment; }

    public void setComment(String comment) {
        this.comment = comment;
    }

    public TypeInfo getTypeInfo() {
        return typeInfo;
    }

    public void setTypeInfo(TypeInfo typeInfo) {
        this.typeInfo = typeInfo;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Field field = (Field) o;
        return allowNull == field.allowNull &&
                Objects.equals(name, field.name) &&
                Objects.equals(typeInfo, field.typeInfo) &&
                Objects.equals(comment, field.comment);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, typeInfo, allowNull, comment);
    }

    @Override
    public String toString() {
        return "Field{" +
                       "name='" + name + '\'' +
                       ", typeInfo=" + typeInfo +
                       ", allowNull=" + allowNull +
                       ", comment='" + comment + '\'' +
                       '}';
    }
}
