"""Presentation metadata only; never generate or change research values."""
import re

RU = {
    'name':'Название','title':'Название','type':'Тип объекта','record_type':'Тип объекта',
    'region':'Регион','city':'Город','address':'Адрес','phone':'Телефон','telephone':'Телефон',
    'phone_scope':'Принадлежность телефона','contact_scope':'Принадлежность контакта',
    'email':'Электронная почта','website':'Официальный сайт','source_url':'Источник информации',
    'review_status':'Статус проверки','created_at':'Дата добавления','contact_proofs':'Подтверждения контактов',
    'price':'Цена','salary':'Зарплата','year':'Год','model':'Модель','manufacturer':'Производитель',
    'author':'Автор','authors':'Авторы','publication_date':'Дата публикации','doi':'DOI',
    'description':'Описание','url':'Ссылка','id':'Идентификатор','rating':'Рейтинг','tags':'Метки',
    'details':'Подробности','published':'Опубликовано','mass':'Масса','color':'Цвет',
}
STATUS_RU={'verified':'Подтверждены требуемые поля','partially_verified':'Проверено частично',
           'needs_review':'Требует проверки','unverified':'Не проверено'}
SCOPE_RU={'individual':'Конкретный объект','department':'Подразделение / отдел',
          'operator_shared':'Общий контакт организации'}


def language(task,plan):
    return 'ru' if re.search('[А-Яа-яЁё]',task) else plan.get('language','en')


def labels(columns,task,plan):
    lang=language(task,plan)
    supplied=plan.get('field_labels',{})
    if not isinstance(supplied,dict):supplied={}
    result=[];seen={}
    for path in columns:
        key=path.removeprefix('data.').removeprefix('record.')
        label=supplied.get(path)
        if not isinstance(label,str) or not label.strip() or len(label)>120:
            if path=='record.type':label='Категория записи' if lang=='ru' else 'Record category'
            elif lang=='ru' and key in RU:label=RU[key]
            else:label=re.sub(r'(?<=[a-z])(?=[A-Z])',' ',key).replace('_',' ').replace('.',' / ').strip().capitalize()
        # Labels themselves must not expose machine prefixes or collide.
        label=label.replace('data.','').replace('record.','').strip() or ('Поле' if lang=='ru' else 'Field')
        base=label;num=seen.get(base.casefold(),0)+1;seen[base.casefold()]=num
        if num>1:label=f'{base} ({num})'
        while label.casefold() in {x.casefold() for x in result}:
            num+=1;label=f'{base} ({num})'
        result.append(label)
    return result,lang
